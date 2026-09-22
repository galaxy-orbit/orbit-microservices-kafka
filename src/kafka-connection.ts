import {
  KafkaEncoder,
  KafkaDecoder,
  API_METADATA,
  API_PRODUCE,
  API_FETCH,
  API_FIND_COORDINATOR,
  API_JOIN_GROUP,
  API_SYNC_GROUP,
  API_HEARTBEAT,
  API_LEAVE_GROUP,
  API_OFFSET_FETCH,
  API_OFFSET_COMMIT,
  ERROR_NONE,
  ERROR_REBALANCE_IN_PROGRESS,
  type BrokerMetadata,
  type TopicMetadata,
  type KafkaRecord,
  type ProduceResponse,
  type FetchResponse,
} from './kafka-protocol';

export interface KafkaConnectionOptions {
  brokers?: string[];
  clientId?: string;
  connectionTimeout?: number;
  requestTimeout?: number;
  ssl?: boolean;
  sasl?: {
    mechanism: 'plain' | 'scram-sha-256' | 'scram-sha-512';
    username: string;
    password: string;
  };
}

interface PendingRequest {
  resolve: (payload: Buffer) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

export class KafkaConnection {
  private options: Required<Omit<KafkaConnectionOptions, 'ssl' | 'sasl'>> & Pick<KafkaConnectionOptions, 'ssl' | 'sasl'>;
  private sockets: Map<string, ReturnType<typeof Bun.connect>> = new Map();
  private brokerMetadata: Map<number, BrokerMetadata> = new Map();
  private topicMetadata: Map<string, TopicMetadata> = new Map();
  private correlationId = 0;
  private pendingRequests: Map<number, PendingRequest> = new Map();
  private buffers: Map<string, Buffer> = new Map();
  private isConnected = false;
  private onErrorCallback: ((err: Error) => void) | null = null;

  constructor(options: KafkaConnectionOptions = {}) {
    this.options = {
      brokers: options.brokers || ['localhost:9092'],
      clientId: options.clientId || 'orbit',
      connectionTimeout: options.connectionTimeout || 10000,
      requestTimeout: options.requestTimeout || 30000,
      ssl: options.ssl,
      sasl: options.sasl,
    };
  }

  onError(callback: (err: Error) => void): void {
    this.onErrorCallback = callback;
  }

  async connect(): Promise<void> {
    if (this.isConnected) return;

    for (const broker of this.options.brokers) {
      try {
        await this.connectToBroker(broker);
      } catch (err) {
        console.error(`[KafkaConnection] Failed to connect to ${broker}:`, err);
      }
    }

    if (this.sockets.size === 0) {
      throw new Error('Failed to connect to any Kafka broker');
    }

    await this.refreshMetadata(null);
    this.isConnected = true;
    console.log(`[KafkaConnection] Connected to ${this.sockets.size} broker(s)`);
  }

  private async connectToBroker(address: string): Promise<void> {
    const [host, portStr] = address.split(':');
    const port = parseInt(portStr) || 9092;

    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        reject(new Error(`Connection timeout to ${address}`));
      }, this.options.connectionTimeout);

      Bun.connect({
        hostname: host,
        port,
        socket: {
          open: (socket) => {
            clearTimeout(timeout);
            this.sockets.set(address, socket as any);
            this.buffers.set(address, Buffer.alloc(0));
            resolve();
          },
          data: (socket, data) => {
            this.handleData(address, Buffer.from(data));
          },
          error: (socket, error) => {
            const err = error instanceof Error ? error : new Error(String(error));
            this.onErrorCallback?.(err);
            clearTimeout(timeout);
            reject(err);
          },
          close: () => {
            this.sockets.delete(address);
            this.buffers.delete(address);
          },
        },
      }).catch((err) => {
        clearTimeout(timeout);
        reject(err);
      });
    });
  }

  private handleData(address: string, data: Buffer): void {
    let buffer = this.buffers.get(address) || Buffer.alloc(0);
    buffer = Buffer.concat([buffer, data]);
    this.buffers.set(address, buffer);

    while (buffer.length >= 4) {
      const messageSize = buffer.readInt32BE(0);
      if (buffer.length < 4 + messageSize) break;

      const message = buffer.subarray(4, 4 + messageSize);
      buffer = buffer.subarray(4 + messageSize);
      this.buffers.set(address, buffer);

      const response = KafkaDecoder.decodeResponse(message);
      const pending = this.pendingRequests.get(response.correlationId);
      if (pending) {
        clearTimeout(pending.timer);
        this.pendingRequests.delete(response.correlationId);
        pending.resolve(response.payload);
      }
    }
  }

  private getNextCorrelationId(): number {
    return ++this.correlationId;
  }

  private async sendRequest(address: string, apiKey: number, apiVersion: number, payload: Buffer): Promise<Buffer> {
    const socket = this.sockets.get(address);
    if (!socket) {
      throw new Error(`Not connected to ${address}`);
    }

    const correlationId = this.getNextCorrelationId();
    const request = KafkaEncoder.encodeRequest(apiKey, apiVersion, correlationId, this.options.clientId, payload);

    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRequests.delete(correlationId);
        reject(new Error('Request timeout'));
      }, this.options.requestTimeout);

      this.pendingRequests.set(correlationId, { resolve, reject, timer });
      (socket as any).write(request);
    });
  }

  private getAnyBroker(): string {
    const brokers = Array.from(this.sockets.keys());
    if (brokers.length === 0) throw new Error('No connected brokers');
    return brokers[Math.floor(Math.random() * brokers.length)];
  }

  private getBrokerAddress(nodeId: number): string | null {
    const broker = this.brokerMetadata.get(nodeId);
    if (!broker) return null;
    return `${broker.host}:${broker.port}`;
  }

  async refreshMetadata(topics: string[] | null): Promise<void> {
    const broker = this.getAnyBroker();
    const payload = KafkaEncoder.encodeMetadataRequest(topics, true);
    const response = await this.sendRequest(broker, API_METADATA, 9, payload);
    const metadata = KafkaDecoder.decodeMetadataResponse(response);

    this.brokerMetadata.clear();
    for (const b of metadata.brokers) {
      this.brokerMetadata.set(b.nodeId, b);
      
      const addr = `${b.host}:${b.port}`;
      if (!this.sockets.has(addr)) {
        try {
          await this.connectToBroker(addr);
        } catch {}
      }
    }

    for (const topic of metadata.topics) {
      if (topic.errorCode === ERROR_NONE) {
        this.topicMetadata.set(topic.name, topic);
      }
    }
  }

  async produce(
    topic: string,
    partition: number,
    records: { key: Buffer | null; value: Buffer; headers?: { key: string; value: Buffer }[] }[],
    acks: number = -1,
    timeout: number = 30000
  ): Promise<ProduceResponse> {
    const topicMeta = this.topicMetadata.get(topic);
    if (!topicMeta) {
      await this.refreshMetadata([topic]);
    }

    const meta = this.topicMetadata.get(topic);
    if (!meta) throw new Error(`Unknown topic: ${topic}`);

    const partitionMeta = meta.partitions.find(p => p.partitionId === partition);
    if (!partitionMeta) throw new Error(`Unknown partition: ${topic}:${partition}`);

    const leaderAddr = this.getBrokerAddress(partitionMeta.leader);
    if (!leaderAddr) throw new Error(`No leader for ${topic}:${partition}`);

    const recordBatch = KafkaEncoder.encodeRecordBatch(records);
    const payload = KafkaEncoder.encodeProduceRequest(acks, timeout, [
      { name: topic, partitions: [{ index: partition, records: recordBatch }] }
    ]);

    const response = await this.sendRequest(leaderAddr, API_PRODUCE, 7, payload);
    return KafkaDecoder.decodeProduceResponse(response);
  }

  async fetch(
    topic: string,
    partition: number,
    offset: bigint,
    maxBytes: number = 1048576,
    maxWaitMs: number = 5000
  ): Promise<KafkaRecord[]> {
    const topicMeta = this.topicMetadata.get(topic);
    if (!topicMeta) {
      await this.refreshMetadata([topic]);
    }

    const meta = this.topicMetadata.get(topic);
    if (!meta) throw new Error(`Unknown topic: ${topic}`);

    const partitionMeta = meta.partitions.find(p => p.partitionId === partition);
    if (!partitionMeta) throw new Error(`Unknown partition: ${topic}:${partition}`);

    const leaderAddr = this.getBrokerAddress(partitionMeta.leader);
    if (!leaderAddr) throw new Error(`No leader for ${topic}:${partition}`);

    const payload = KafkaEncoder.encodeFetchRequest(
      -1,
      maxWaitMs,
      1,
      maxBytes,
      0,
      [{ name: topic, partitions: [{ index: partition, fetchOffset: offset, maxBytes }] }]
    );

    const response = await this.sendRequest(leaderAddr, API_FETCH, 11, payload);
    const fetchResponse = KafkaDecoder.decodeFetchResponse(response);

    const records: KafkaRecord[] = [];
    for (const t of fetchResponse.topics) {
      for (const p of t.partitions) {
        for (const batch of p.records) {
          records.push(...batch.records);
        }
      }
    }

    return records;
  }

  async findCoordinator(groupId: string): Promise<{ nodeId: number; host: string; port: number }> {
    const broker = this.getAnyBroker();
    const payload = KafkaEncoder.encodeFindCoordinatorRequest(groupId, 0);
    const response = await this.sendRequest(broker, API_FIND_COORDINATOR, 3, payload);
    const result = KafkaDecoder.decodeFindCoordinatorResponse(response);

    if (result.errorCode !== ERROR_NONE) {
      throw new Error(`FindCoordinator error: ${result.errorCode}`);
    }

    const addr = `${result.host}:${result.port}`;
    if (!this.sockets.has(addr)) {
      await this.connectToBroker(addr);
    }

    return { nodeId: result.nodeId, host: result.host, port: result.port };
  }

  async joinGroup(
    groupId: string,
    memberId: string,
    sessionTimeout: number,
    rebalanceTimeout: number,
    protocolType: string,
    protocols: { name: string; metadata: Buffer }[]
  ): Promise<{
    errorCode: number;
    generationId: number;
    protocolName: string;
    leader: string;
    memberId: string;
    members: { memberId: string; metadata: Buffer }[];
  }> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeJoinGroupRequest(
      groupId,
      sessionTimeout,
      rebalanceTimeout,
      memberId,
      protocolType,
      protocols
    );

    const response = await this.sendRequest(addr, API_JOIN_GROUP, 7, payload);
    return KafkaDecoder.decodeJoinGroupResponse(response);
  }

  async syncGroup(
    groupId: string,
    generationId: number,
    memberId: string,
    assignments: { memberId: string; assignment: Buffer }[]
  ): Promise<{ errorCode: number; assignment: Buffer }> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeSyncGroupRequest(groupId, generationId, memberId, assignments);
    const response = await this.sendRequest(addr, API_SYNC_GROUP, 5, payload);
    return KafkaDecoder.decodeSyncGroupResponse(response);
  }

  async heartbeat(groupId: string, generationId: number, memberId: string): Promise<number> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeHeartbeatRequest(groupId, generationId, memberId);
    const response = await this.sendRequest(addr, API_HEARTBEAT, 4, payload);
    const result = KafkaDecoder.decodeHeartbeatResponse(response);
    return result.errorCode;
  }

  async leaveGroup(groupId: string, memberId: string): Promise<void> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeLeaveGroupRequest(groupId, memberId);
    await this.sendRequest(addr, API_LEAVE_GROUP, 2, payload);
  }

  async fetchOffsets(
    groupId: string,
    topics: { name: string; partitions: number[] }[]
  ): Promise<Map<string, Map<number, bigint>>> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeOffsetFetchRequest(groupId, topics);
    const response = await this.sendRequest(addr, API_OFFSET_FETCH, 5, payload);
    const result = KafkaDecoder.decodeOffsetFetchResponse(response);

    const offsets = new Map<string, Map<number, bigint>>();
    for (const topic of result.topics) {
      const partitionOffsets = new Map<number, bigint>();
      for (const partition of topic.partitions) {
        if (partition.errorCode === ERROR_NONE && partition.offset >= 0n) {
          partitionOffsets.set(partition.index, partition.offset);
        }
      }
      offsets.set(topic.name, partitionOffsets);
    }

    return offsets;
  }

  async commitOffsets(
    groupId: string,
    generationId: number,
    memberId: string,
    topics: { name: string; partitions: { index: number; offset: bigint }[] }[]
  ): Promise<void> {
    const coordinator = await this.findCoordinator(groupId);
    const addr = `${coordinator.host}:${coordinator.port}`;

    const payload = KafkaEncoder.encodeOffsetCommitRequest(
      groupId,
      generationId,
      memberId,
      topics.map(t => ({
        name: t.name,
        partitions: t.partitions.map(p => ({
          index: p.index,
          offset: p.offset,
          metadata: '',
        })),
      }))
    );

    await this.sendRequest(addr, API_OFFSET_COMMIT, 7, payload);
  }

  getTopicPartitions(topic: string): number[] {
    const meta = this.topicMetadata.get(topic);
    if (!meta) return [];
    return meta.partitions.map(p => p.partitionId);
  }

  async close(): Promise<void> {
    for (const [id, pending] of this.pendingRequests) {
      clearTimeout(pending.timer);
      pending.reject(new Error('Connection closed'));
    }
    this.pendingRequests.clear();

    for (const socket of this.sockets.values()) {
      (socket as any).end();
    }
    this.sockets.clear();
    this.buffers.clear();
    this.brokerMetadata.clear();
    this.topicMetadata.clear();
    this.isConnected = false;
  }

  get connected(): boolean {
    return this.isConnected;
  }
}
