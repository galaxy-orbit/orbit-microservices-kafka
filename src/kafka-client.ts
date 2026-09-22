import { ClientProxy, type ReadPacket, type WritePacket } from '@galaxy-stack/orbit-microservices';
import { KafkaConnection, type KafkaConnectionOptions } from './kafka-connection';
import type { KafkaRecord } from './kafka-protocol';

export interface KafkaClientOptions extends Partial<KafkaConnectionOptions> {
  acks?: -1 | 0 | 1;
  timeout?: number;
  compression?: 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';
  serializer?: {
    serialize: (value: any) => string;
    deserialize: (value: string) => any;
  };
}

export class KafkaClient extends ClientProxy {
  private readonly options: KafkaClientOptions;
  private connection: KafkaConnection | null = null;
  private kafkaPendingRequests: Map<string, { resolve: Function; reject: Function; timer: ReturnType<typeof setTimeout> }> = new Map();
  private replyTopic = '';
  private replyPartition = 0;
  private replyOffset = 0n;
  private replyFetchTimer: ReturnType<typeof setInterval> | null = null;
  private serializer: { serialize: (v: any) => string; deserialize: (v: string) => any };

  protected publish(packet: ReadPacket, callback: (packet: WritePacket) => void): () => void {
    // KafkaClient overrides send() with a correlation-ID based flow,
    // so the generic publish hook is intentionally a no-op.
    void packet;
    void callback;
    return () => {};
  }

  constructor(options: KafkaClientOptions = {}) {
    super();
    this.options = {
      brokers: options.brokers || ['localhost:9092'],
      clientId: options.clientId || 'orbit-client',
      acks: options.acks ?? -1,
      timeout: options.timeout || 30000,
      compression: options.compression || 'none',
      ...options,
    };
    
    this.serializer = options.serializer || {
      serialize: JSON.stringify,
      deserialize: JSON.parse,
    };
  }

  async connect(): Promise<void> {
    if (this.isConnected) return;

    this.connection = new KafkaConnection({
      brokers: this.options.brokers,
      clientId: this.options.clientId,
      connectionTimeout: 10000,
      requestTimeout: 30000,
    });

    this.connection.onError((err) => {
      console.error('[KafkaClient] Connection error:', err.message);
    });

    await this.connection.connect();
    await this.setupReplyTopic();
    this.startReplyFetching();
    
    this.isConnected = true;
    console.log('[KafkaClient] Connected to Kafka');
  }

  private async setupReplyTopic(): Promise<void> {
    this.replyTopic = `orbit-reply-${this.options.clientId}-${Date.now()}`;
    this.replyPartition = 0;
    
    await this.connection!.refreshMetadata([this.replyTopic]);
    
    const partitions = this.connection!.getTopicPartitions(this.replyTopic);
    if (partitions.length === 0) {
      console.log(`[KafkaClient] Reply topic ${this.replyTopic} will be auto-created on first produce`);
    }
    
    console.log(`[KafkaClient] Reply topic: ${this.replyTopic}`);
  }

  private startReplyFetching(): void {
    this.replyFetchTimer = setInterval(async () => {
      if (!this.isConnected || this.kafkaPendingRequests.size === 0) return;

      try {
        const records = await this.connection!.fetch(
          this.replyTopic,
          this.replyPartition,
          this.replyOffset,
          1048576,
          100
        );

        for (const record of records) {
          this.handleReply(record);
          this.replyOffset = record.offset + 1n;
        }
      } catch {}
    }, 50);
  }

  private handleReply(record: KafkaRecord): void {
    try {
      const value = record.value.toString('utf8');
      const reply = this.serializer.deserialize(value);
      
      const correlationId = reply.correlationId;
      if (!correlationId) return;

      const pending = this.kafkaPendingRequests.get(correlationId);
      if (!pending) return;

      clearTimeout(pending.timer);
      this.kafkaPendingRequests.delete(correlationId);

      if (reply.error) {
        pending.reject(new Error(reply.error.message || 'Unknown error'));
      } else {
        pending.resolve(reply.response);
      }
    } catch (err) {
      console.error('[KafkaClient] Error handling reply:', err);
    }
  }

  protected async dispatchEvent(packet: ReadPacket): Promise<void> {
    await this.connect();
    
    const topic = this.getEventTopic(packet.pattern);
    await this.connection!.refreshMetadata([topic]);
    
    const partitions = this.connection!.getTopicPartitions(topic);
    const partition = partitions.length > 0 ? partitions[0] : 0;
    
    const value = Buffer.from(this.serializer.serialize({
      pattern: packet.pattern,
      data: packet.data,
    }));

    await this.connection!.produce(topic, partition, [{ key: null, value }], this.options.acks!, this.options.timeout!);
  }

  send<TResult = any>(pattern: any, data: any): Promise<TResult> {
    return new Promise(async (resolve, reject) => {
      try {
        await this.connect();

        const correlationId = this.generateId();
        const topic = this.getRequestTopic(pattern);
        
        await this.connection!.refreshMetadata([topic, this.replyTopic]);
        
        const partitions = this.connection!.getTopicPartitions(topic);
        const partition = partitions.length > 0 ? partitions[0] : 0;

        const timer = setTimeout(() => {
          if (this.kafkaPendingRequests.has(correlationId)) {
            this.kafkaPendingRequests.delete(correlationId);
            reject(new Error('Request timeout'));
          }
        }, this.options.timeout!);

        this.kafkaPendingRequests.set(correlationId, { resolve, reject, timer });

        const value = Buffer.from(this.serializer.serialize({
          data,
          replyTopic: this.replyTopic,
          replyPartition: this.replyPartition,
          correlationId,
        }));

        await this.connection!.produce(topic, partition, [{ key: null, value }], this.options.acks!, this.options.timeout!);
      } catch (error) {
        reject(error);
      }
    });
  }

  private getRequestTopic(pattern: string | object): string {
    const patternStr = typeof pattern === 'object' ? JSON.stringify(pattern) : pattern;
    return `orbit-rpc-${patternStr.replace(/\//g, '-')}`;
  }

  private getEventTopic(pattern: string | object): string {
    const patternStr = typeof pattern === 'object' ? JSON.stringify(pattern) : pattern;
    return `orbit-event-${patternStr.replace(/\//g, '-')}`;
  }

  async close(): Promise<void> {
    this.isConnected = false;
    
    if (this.replyFetchTimer) {
      clearInterval(this.replyFetchTimer);
      this.replyFetchTimer = null;
    }
    
    for (const [id, pending] of this.kafkaPendingRequests) {
      clearTimeout(pending.timer);
      pending.reject(new Error('Client closed'));
    }
    this.kafkaPendingRequests.clear();

    if (this.connection) {
      await this.connection.close();
      this.connection = null;
    }
    
    console.log('[KafkaClient] Closed');
  }

  get connected(): boolean {
    return this.isConnected;
  }
}
