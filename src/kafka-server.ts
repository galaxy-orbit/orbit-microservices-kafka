import { Server, type TransportOptions, type OutgoingMessage, type MessageHandler } from '@galaxy-stack/orbit-microservices';
import { KafkaConnection, type KafkaConnectionOptions } from './kafka-connection';
import { KafkaEncoder, ERROR_NONE, ERROR_REBALANCE_IN_PROGRESS, type KafkaRecord } from './kafka-protocol';

export interface KafkaServerOptions extends TransportOptions, Partial<KafkaConnectionOptions> {
  groupId?: string;
  sessionTimeout?: number;
  rebalanceTimeout?: number;
  heartbeatInterval?: number;
  maxBytesPerPartition?: number;
  maxWaitTimeInMs?: number;
  fromBeginning?: boolean;
  autoCommit?: boolean;
  autoCommitInterval?: number;
  serializer?: {
    serialize: (value: any) => string;
    deserialize: (value: string) => any;
  };
}

interface ConsumerState {
  memberId: string;
  generationId: number;
  assignment: Map<string, number[]>;
  offsets: Map<string, Map<number, bigint>>;
}

export class KafkaServer extends Server {
  private readonly options: KafkaServerOptions;
  private connection: KafkaConnection | null = null;
  private isListening = false;
  private consumerState: ConsumerState | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private fetchTimer: ReturnType<typeof setInterval> | null = null;
  private autoCommitTimer: ReturnType<typeof setInterval> | null = null;
  private subscriptions: Map<string, MessageHandler> = new Map();
  private serializer: { serialize: (v: any) => string; deserialize: (v: string) => any };

  constructor(options: KafkaServerOptions = {}) {
    super();
    this.options = {
      brokers: options.brokers || ['localhost:9092'],
      clientId: options.clientId || 'orbit-server',
      groupId: options.groupId || 'orbit-group',
      sessionTimeout: options.sessionTimeout || 30000,
      rebalanceTimeout: options.rebalanceTimeout || 60000,
      heartbeatInterval: options.heartbeatInterval || 3000,
      maxBytesPerPartition: options.maxBytesPerPartition || 1048576,
      maxWaitTimeInMs: options.maxWaitTimeInMs || 5000,
      fromBeginning: options.fromBeginning ?? false,
      autoCommit: options.autoCommit ?? true,
      autoCommitInterval: options.autoCommitInterval || 5000,
      ...options,
    };
    
    this.serializer = options.serializer || {
      serialize: JSON.stringify,
      deserialize: JSON.parse,
    };
  }

  async listen(callback?: () => void): Promise<void> {
    try {
      await this.connect();
      this.isListening = true;
      await this.bindHandlers();
      await this.joinConsumerGroup();
      this.startHeartbeat();
      this.startFetching();
      if (this.options.autoCommit) {
        this.startAutoCommit();
      }
      console.log(`[KafkaServer] Listening as consumer group: ${this.options.groupId}`);
      callback?.();
    } catch (error) {
      console.error('[KafkaServer] Failed to start:', error);
      throw error;
    }
  }

  private async connect(): Promise<void> {
    this.connection = new KafkaConnection({
      brokers: this.options.brokers,
      clientId: this.options.clientId,
      connectionTimeout: 10000,
      requestTimeout: 30000,
    });

    this.connection.onError((err) => {
      console.error('[KafkaServer] Connection error:', err.message);
    });

    await this.connection.connect();
    console.log('[KafkaServer] Connected to Kafka');
  }

  protected async bindHandlers(): Promise<void> {
    const handlers = this.getHandlers();
    
    for (const [pattern, handler] of handlers) {
      const topic = this.getRequestTopic(pattern);
      this.subscriptions.set(topic, handler);
      await this.connection!.refreshMetadata([topic]);
      console.log(`[KafkaServer] Subscribing to topic: ${topic}`);
    }
  }

  private async joinConsumerGroup(): Promise<void> {
    const topics = Array.from(this.subscriptions.keys());
    if (topics.length === 0) return;

    const protocolMetadata = this.encodeConsumerProtocolMetadata(topics);

    const joinResult = await this.connection!.joinGroup(
      this.options.groupId!,
      '',
      this.options.sessionTimeout!,
      this.options.rebalanceTimeout!,
      'consumer',
      [{ name: 'range', metadata: protocolMetadata }]
    );

    if (joinResult.errorCode !== ERROR_NONE) {
      throw new Error(`JoinGroup error: ${joinResult.errorCode}`);
    }

    console.log(`[KafkaServer] Joined group, memberId: ${joinResult.memberId}, generation: ${joinResult.generationId}`);

    let assignments: { memberId: string; assignment: Buffer }[] = [];
    
    if (joinResult.leader === joinResult.memberId) {
      assignments = this.assignPartitions(joinResult.members, topics);
    }

    const syncResult = await this.connection!.syncGroup(
      this.options.groupId!,
      joinResult.generationId,
      joinResult.memberId,
      assignments
    );

    if (syncResult.errorCode !== ERROR_NONE) {
      throw new Error(`SyncGroup error: ${syncResult.errorCode}`);
    }

    const assignment = this.decodeConsumerProtocolAssignment(syncResult.assignment);

    const storedOffsets = await this.connection!.fetchOffsets(
      this.options.groupId!,
      topics.map(t => ({ name: t, partitions: assignment.get(t) || [] }))
    );

    const offsets = new Map<string, Map<number, bigint>>();
    for (const topic of topics) {
      const partitionOffsets = new Map<number, bigint>();
      const assignedPartitions = assignment.get(topic) || [];
      const stored = storedOffsets.get(topic) || new Map();
      
      for (const partition of assignedPartitions) {
        const offset = stored.get(partition);
        if (offset !== undefined && offset >= 0n) {
          partitionOffsets.set(partition, offset);
        } else {
          partitionOffsets.set(partition, this.options.fromBeginning ? 0n : -1n);
        }
      }
      offsets.set(topic, partitionOffsets);
    }

    this.consumerState = {
      memberId: joinResult.memberId,
      generationId: joinResult.generationId,
      assignment,
      offsets,
    };

    console.log(`[KafkaServer] Assigned partitions:`, Object.fromEntries(assignment));
  }

  private encodeConsumerProtocolMetadata(topics: string[]): Buffer {
    const encoder = new KafkaEncoder();
    encoder.writeInt16(0); // version
    encoder.writeArray(topics, (topic) => encoder.writeString(topic));
    encoder.writeBytes(null); // user_data
    return encoder.toBuffer();
  }

  private assignPartitions(
    members: { memberId: string; metadata: Buffer }[],
    topics: string[]
  ): { memberId: string; assignment: Buffer }[] {
    const assignments: { memberId: string; assignment: Buffer }[] = [];
    
    const partitionsByTopic = new Map<string, number[]>();
    for (const topic of topics) {
      partitionsByTopic.set(topic, this.connection!.getTopicPartitions(topic));
    }

    const memberAssignments = new Map<string, Map<string, number[]>>();
    for (const member of members) {
      memberAssignments.set(member.memberId, new Map());
    }

    for (const [topic, partitions] of partitionsByTopic) {
      const memberIds = Array.from(memberAssignments.keys());
      for (let i = 0; i < partitions.length; i++) {
        const memberId = memberIds[i % memberIds.length];
        const memberTopics = memberAssignments.get(memberId)!;
        if (!memberTopics.has(topic)) {
          memberTopics.set(topic, []);
        }
        memberTopics.get(topic)!.push(partitions[i]);
      }
    }

    for (const [memberId, topicPartitions] of memberAssignments) {
      const encoder = new KafkaEncoder();
      encoder.writeInt16(0); // version
      encoder.writeInt32(topicPartitions.size);
      
      for (const [topic, partitions] of topicPartitions) {
        encoder.writeString(topic);
        encoder.writeInt32(partitions.length);
        for (const partition of partitions) {
          encoder.writeInt32(partition);
        }
      }
      
      encoder.writeBytes(null); // user_data
      
      assignments.push({ memberId, assignment: encoder.toBuffer() });
    }

    return assignments;
  }

  private decodeConsumerProtocolAssignment(data: Buffer): Map<string, number[]> {
    const assignment = new Map<string, number[]>();
    if (data.length === 0) return assignment;

    let offset = 0;
    offset += 2; // version
    
    const topicCount = data.readInt32BE(offset);
    offset += 4;
    
    for (let i = 0; i < topicCount; i++) {
      const topicLen = data.readInt16BE(offset);
      offset += 2;
      const topic = data.toString('utf8', offset, offset + topicLen);
      offset += topicLen;
      
      const partitionCount = data.readInt32BE(offset);
      offset += 4;
      
      const partitions: number[] = [];
      for (let j = 0; j < partitionCount; j++) {
        partitions.push(data.readInt32BE(offset));
        offset += 4;
      }
      
      assignment.set(topic, partitions);
    }

    return assignment;
  }

  private startHeartbeat(): void {
    this.heartbeatTimer = setInterval(async () => {
      if (!this.isListening || !this.consumerState) return;

      try {
        const errorCode = await this.connection!.heartbeat(
          this.options.groupId!,
          this.consumerState.generationId,
          this.consumerState.memberId
        );

        if (errorCode === ERROR_REBALANCE_IN_PROGRESS) {
          console.log('[KafkaServer] Rebalance triggered, rejoining...');
          await this.joinConsumerGroup();
        }
      } catch (err) {
        console.error('[KafkaServer] Heartbeat error:', err);
      }
    }, this.options.heartbeatInterval!);
  }

  private startFetching(): void {
    this.fetchTimer = setInterval(async () => {
      if (!this.isListening || !this.consumerState) return;

      try {
        await this.fetchMessages();
      } catch (err) {
        console.error('[KafkaServer] Fetch error:', err);
      }
    }, 100);
  }

  private async fetchMessages(): Promise<void> {
    if (!this.consumerState) return;

    for (const [topic, partitions] of this.consumerState.assignment) {
      const handler = this.subscriptions.get(topic);
      if (!handler) continue;

      const offsets = this.consumerState.offsets.get(topic) || new Map();

      for (const partition of partitions) {
        let offset = offsets.get(partition) ?? 0n;
        if (offset < 0n) offset = 0n;

        try {
          const records = await this.connection!.fetch(
            topic,
            partition,
            offset,
            this.options.maxBytesPerPartition!,
            this.options.maxWaitTimeInMs!
          );

          for (const record of records) {
            await this.processRecord(topic, record, handler);
            offsets.set(partition, record.offset + 1n);
          }

          this.consumerState.offsets.set(topic, offsets);
        } catch (err) {
          console.error(`[KafkaServer] Error fetching ${topic}:${partition}:`, err);
        }
      }
    }
  }

  private async processRecord(
    topic: string,
    record: KafkaRecord,
    handler: MessageHandler
  ): Promise<void> {
    try {
      const value = record.value.toString('utf8');
      const message = this.serializer.deserialize(value);
      
      const key = record.key?.toString('utf8');
      const headers: Record<string, string> = {};
      for (const h of record.headers) {
        headers[h.key] = h.value.toString('utf8');
      }

      const isRpc = message.replyTopic && message.correlationId;

      if (isRpc) {
        const startTime = performance.now();
        
        const respond = async (response: OutgoingMessage) => {
          const duration = Math.round(performance.now() - startTime);
          
          const replyContent = Buffer.from(this.serializer.serialize({
            response: response.response,
            error: response.err ? { message: response.err } : undefined,
            correlationId: message.correlationId,
            duration,
          }));

          const produceResult = await this.connection!.produce(
            message.replyTopic,
            message.replyPartition || 0,
            [{ key: null, value: replyContent }]
          );
          
          for (const t of produceResult.topics) {
            for (const p of t.partitions) {
              if (p.errorCode !== ERROR_NONE) {
                console.error(`[KafkaServer] Produce error on ${t.name}:${p.partitionIndex}: ${p.errorCode}`);
              }
            }
          }
        };

        // Call the resolved subscription handler directly: `topic` is the
        // Kafka topic (e.g. orbit-rpc-math-Sum), which is not the pattern key
        // stored in Server.messageHandlers, so super.handleMessage() would
        // always report "No handler for pattern".
        try {
          const context = {
            getPattern: () => topic,
            getData: () => message.data,
            getArgs: () => [message.data],
          };
          const result = await handler(message.data, context);
          await respond({ response: result });
        } catch (error: any) {
          await respond({ err: error?.message || 'Internal error', response: null });
        }
      } else {
        await handler(message.data || message);
      }
    } catch (err) {
      console.error('[KafkaServer] Error processing record:', err);
    }
  }

  private startAutoCommit(): void {
    this.autoCommitTimer = setInterval(async () => {
      if (!this.isListening || !this.consumerState) return;

      try {
        await this.commitOffsets();
      } catch (err) {
        console.error('[KafkaServer] Auto-commit error:', err);
      }
    }, this.options.autoCommitInterval!);
  }

  private async commitOffsets(): Promise<void> {
    if (!this.consumerState) return;

    const topics: { name: string; partitions: { index: number; offset: bigint }[] }[] = [];

    for (const [topic, partitionOffsets] of this.consumerState.offsets) {
      const partitions: { index: number; offset: bigint }[] = [];
      for (const [partition, offset] of partitionOffsets) {
        if (offset >= 0n) {
          partitions.push({ index: partition, offset });
        }
      }
      if (partitions.length > 0) {
        topics.push({ name: topic, partitions });
      }
    }

    if (topics.length === 0) return;

    await this.connection!.commitOffsets(
      this.options.groupId!,
      this.consumerState.generationId,
      this.consumerState.memberId,
      topics
    );
  }

  private getRequestTopic(pattern: string | object): string {
    const patternStr = typeof pattern === 'object' ? JSON.stringify(pattern) : pattern;
    return `orbit-rpc-${patternStr.replace(/\//g, '-')}`;
  }

  async close(): Promise<void> {
    this.isListening = false;
    
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    
    if (this.fetchTimer) {
      clearInterval(this.fetchTimer);
      this.fetchTimer = null;
    }
    
    if (this.autoCommitTimer) {
      clearInterval(this.autoCommitTimer);
      this.autoCommitTimer = null;
    }

    if (this.consumerState && this.connection) {
      try {
        await this.commitOffsets();
        await this.connection.leaveGroup(this.options.groupId!, this.consumerState.memberId);
      } catch {}
    }

    if (this.connection) {
      await this.connection.close();
      this.connection = null;
    }

    this.consumerState = null;
    this.subscriptions.clear();
    console.log('[KafkaServer] Closed');
  }

  get listening(): boolean {
    return this.isListening;
  }
}
