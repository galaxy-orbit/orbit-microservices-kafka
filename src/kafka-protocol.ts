export const API_PRODUCE = 0;
export const API_FETCH = 1;
export const API_LIST_OFFSETS = 2;
export const API_METADATA = 3;
export const API_OFFSET_COMMIT = 8;
export const API_OFFSET_FETCH = 9;
export const API_FIND_COORDINATOR = 10;
export const API_JOIN_GROUP = 11;
export const API_HEARTBEAT = 12;
export const API_LEAVE_GROUP = 13;
export const API_SYNC_GROUP = 14;
export const API_DESCRIBE_GROUPS = 15;
export const API_LIST_GROUPS = 16;
export const API_SASL_HANDSHAKE = 17;
export const API_API_VERSIONS = 18;
export const API_CREATE_TOPICS = 19;
export const API_DELETE_TOPICS = 20;
export const API_SASL_AUTHENTICATE = 36;

export const ERROR_NONE = 0;
export const ERROR_UNKNOWN = -1;
export const ERROR_OFFSET_OUT_OF_RANGE = 1;
export const ERROR_CORRUPT_MESSAGE = 2;
export const ERROR_UNKNOWN_TOPIC_OR_PARTITION = 3;
export const ERROR_LEADER_NOT_AVAILABLE = 5;
export const ERROR_NOT_LEADER = 6;
export const ERROR_REQUEST_TIMED_OUT = 7;
export const ERROR_COORDINATOR_NOT_AVAILABLE = 15;
export const ERROR_NOT_COORDINATOR = 16;
export const ERROR_REBALANCE_IN_PROGRESS = 27;

export interface KafkaRequest {
  apiKey: number;
  apiVersion: number;
  correlationId: number;
  clientId: string;
  payload: Buffer;
}

export interface KafkaResponse {
  correlationId: number;
  payload: Buffer;
}

export interface TopicMetadata {
  errorCode: number;
  name: string;
  partitions: PartitionMetadata[];
}

export interface PartitionMetadata {
  errorCode: number;
  partitionId: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

export interface BrokerMetadata {
  nodeId: number;
  host: string;
  port: number;
}

export interface FetchResponse {
  throttleTimeMs: number;
  topics: {
    name: string;
    partitions: {
      partitionIndex: number;
      errorCode: number;
      highWatermark: bigint;
      records: RecordBatch[];
    }[];
  }[];
}

export interface RecordBatch {
  baseOffset: bigint;
  records: KafkaRecord[];
}

export interface KafkaRecord {
  offset: bigint;
  key: Buffer | null;
  value: Buffer;
  headers: { key: string; value: Buffer }[];
  timestamp: bigint;
}

export interface ProduceResponse {
  topics: {
    name: string;
    partitions: {
      partitionIndex: number;
      errorCode: number;
      baseOffset: bigint;
    }[];
  }[];
}

export class KafkaEncoder {
  private buffer: Buffer;
  private offset: number;

  constructor(size = 1024) {
    this.buffer = Buffer.alloc(size);
    this.offset = 0;
  }

  private ensureCapacity(needed: number): void {
    if (this.offset + needed > this.buffer.length) {
      const newSize = Math.max(this.buffer.length * 2, this.offset + needed);
      const newBuffer = Buffer.alloc(newSize);
      this.buffer.copy(newBuffer);
      this.buffer = newBuffer;
    }
  }

  writeInt8(value: number): this {
    this.ensureCapacity(1);
    this.buffer.writeInt8(value, this.offset);
    this.offset += 1;
    return this;
  }

  writeInt16(value: number): this {
    this.ensureCapacity(2);
    this.buffer.writeInt16BE(value, this.offset);
    this.offset += 2;
    return this;
  }

  writeInt32(value: number): this {
    this.ensureCapacity(4);
    this.buffer.writeInt32BE(value, this.offset);
    this.offset += 4;
    return this;
  }

  writeInt64(value: bigint): this {
    this.ensureCapacity(8);
    this.buffer.writeBigInt64BE(value, this.offset);
    this.offset += 8;
    return this;
  }

  writeString(str: string | null): this {
    if (str === null) {
      return this.writeInt16(-1);
    }
    const bytes = Buffer.from(str, 'utf8');
    this.writeInt16(bytes.length);
    this.ensureCapacity(bytes.length);
    bytes.copy(this.buffer, this.offset);
    this.offset += bytes.length;
    return this;
  }

  writeNullableString(str: string | null | undefined): this {
    return this.writeString(str ?? null);
  }

  writeBytes(bytes: Buffer | null): this {
    if (bytes === null) {
      return this.writeInt32(-1);
    }
    this.writeInt32(bytes.length);
    this.ensureCapacity(bytes.length);
    bytes.copy(this.buffer, this.offset);
    this.offset += bytes.length;
    return this;
  }

  writeVarInt(value: number): this {
    const zigzag = (value << 1) ^ (value >> 31);
    return this.writeUVarInt(zigzag);
  }

  writeUVarInt(value: number): this {
    while ((value & ~0x7f) !== 0) {
      // continuation byte occupies 0x80-0xFF — must write unsigned
      this.ensureCapacity(1);
      this.buffer[this.offset++] = ((value & 0x7f) | 0x80) & 0xff;
      value >>>= 7;
    }
    return this.writeInt8(value & 0x7f);
  }

  writeVarLong(value: bigint): this {
    const zigzag = (value << 1n) ^ (value >> 63n);
    return this.writeUVarLong(zigzag);
  }

  writeUVarLong(value: bigint): this {
    while ((value & ~0x7fn) !== 0n) {
      this.ensureCapacity(1);
      this.buffer[this.offset++] = Number((value & 0x7fn) | 0x80n) & 0xff;
      value >>= 7n;
    }
    return this.writeInt8(Number(value & 0x7fn));
  }

  writeCompactString(str: string | null): this {
    if (str === null) {
      return this.writeUVarInt(0);
    }
    const bytes = Buffer.from(str, 'utf8');
    this.writeUVarInt(bytes.length + 1);
    this.ensureCapacity(bytes.length);
    bytes.copy(this.buffer, this.offset);
    this.offset += bytes.length;
    return this;
  }

  writeCompactBytes(bytes: Buffer | null): this {
    if (bytes === null) {
      return this.writeUVarInt(0);
    }
    this.writeUVarInt(bytes.length + 1);
    this.ensureCapacity(bytes.length);
    bytes.copy(this.buffer, this.offset);
    this.offset += bytes.length;
    return this;
  }

  writeArray<T>(items: T[] | null, writer: (item: T) => void): this {
    if (items === null) {
      return this.writeInt32(-1);
    }
    this.writeInt32(items.length);
    for (const item of items) {
      writer(item);
    }
    return this;
  }

  writeCompactArray<T>(items: T[] | null, writer: (item: T) => void): this {
    if (items === null) {
      return this.writeUVarInt(0);
    }
    this.writeUVarInt(items.length + 1);
    for (const item of items) {
      writer(item);
    }
    return this;
  }

  writeRaw(bytes: Buffer): this {
    this.ensureCapacity(bytes.length);
    bytes.copy(this.buffer, this.offset);
    this.offset += bytes.length;
    return this;
  }

  toBuffer(): Buffer {
    return this.buffer.subarray(0, this.offset);
  }

  get length(): number {
    return this.offset;
  }

  static encodeRequest(apiKey: number, apiVersion: number, correlationId: number, clientId: string, payload: Buffer): Buffer {
    const headerSize = 2 + 2 + 4 + 2 + Buffer.byteLength(clientId, 'utf8');
    const totalSize = headerSize + payload.length;
    
    const encoder = new KafkaEncoder(4 + totalSize);
    encoder.writeInt32(totalSize);
    encoder.writeInt16(apiKey);
    encoder.writeInt16(apiVersion);
    encoder.writeInt32(correlationId);
    encoder.writeString(clientId);
    encoder.writeRaw(payload);
    
    return encoder.toBuffer();
  }

  static encodeMetadataRequest(topics: string[] | null, allowAutoTopicCreation: boolean): Buffer {
    const encoder = new KafkaEncoder();
    
    if (topics === null) {
      encoder.writeInt32(-1);
    } else {
      encoder.writeInt32(topics.length);
      for (const topic of topics) {
        encoder.writeString(topic);
      }
    }
    encoder.writeInt8(allowAutoTopicCreation ? 1 : 0);
    
    return encoder.toBuffer();
  }

  static encodeProduceRequest(
    acks: number,
    timeout: number,
    topics: { name: string; partitions: { index: number; records: Buffer }[] }[]
  ): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeInt16(acks);
    encoder.writeInt32(timeout);
    encoder.writeInt32(topics.length);
    
    for (const topic of topics) {
      encoder.writeString(topic.name);
      encoder.writeInt32(topic.partitions.length);
      
      for (const partition of topic.partitions) {
        encoder.writeInt32(partition.index);
        encoder.writeBytes(partition.records);
      }
    }
    
    return encoder.toBuffer();
  }

  static encodeFetchRequest(
    replicaId: number,
    maxWaitMs: number,
    minBytes: number,
    maxBytes: number,
    isolationLevel: number,
    topics: { name: string; partitions: { index: number; fetchOffset: bigint; maxBytes: number }[] }[]
  ): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeInt32(replicaId);
    encoder.writeInt32(maxWaitMs);
    encoder.writeInt32(minBytes);
    encoder.writeInt32(maxBytes);
    encoder.writeInt8(isolationLevel);
    encoder.writeInt32(0); // session_id
    encoder.writeInt32(-1); // session_epoch
    encoder.writeInt32(topics.length);
    
    for (const topic of topics) {
      encoder.writeString(topic.name);
      encoder.writeInt32(topic.partitions.length);
      
      for (const partition of topic.partitions) {
        encoder.writeInt32(partition.index);
        encoder.writeInt32(-1); // current_leader_epoch
        encoder.writeInt64(partition.fetchOffset);
        encoder.writeInt32(-1); // log_start_offset
        encoder.writeInt32(partition.maxBytes);
      }
    }
    
    encoder.writeInt32(0); // forgotten_topics
    encoder.writeString(''); // rack_id
    
    return encoder.toBuffer();
  }

  static encodeFindCoordinatorRequest(key: string, keyType: number): Buffer {
    const encoder = new KafkaEncoder();
    encoder.writeString(key);
    encoder.writeInt8(keyType);
    return encoder.toBuffer();
  }

  static encodeJoinGroupRequest(
    groupId: string,
    sessionTimeout: number,
    rebalanceTimeout: number,
    memberId: string,
    protocolType: string,
    protocols: { name: string; metadata: Buffer }[]
  ): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeString(groupId);
    encoder.writeInt32(sessionTimeout);
    encoder.writeInt32(rebalanceTimeout);
    encoder.writeString(memberId);
    encoder.writeString(null); // group_instance_id
    encoder.writeString(protocolType);
    encoder.writeInt32(protocols.length);
    
    for (const protocol of protocols) {
      encoder.writeString(protocol.name);
      encoder.writeBytes(protocol.metadata);
    }
    
    return encoder.toBuffer();
  }

  static encodeSyncGroupRequest(
    groupId: string,
    generationId: number,
    memberId: string,
    assignments: { memberId: string; assignment: Buffer }[]
  ): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeString(groupId);
    encoder.writeInt32(generationId);
    encoder.writeString(memberId);
    encoder.writeString(null); // group_instance_id
    encoder.writeInt32(assignments.length);
    
    for (const assignment of assignments) {
      encoder.writeString(assignment.memberId);
      encoder.writeBytes(assignment.assignment);
    }
    
    return encoder.toBuffer();
  }

  static encodeHeartbeatRequest(groupId: string, generationId: number, memberId: string): Buffer {
    const encoder = new KafkaEncoder();
    encoder.writeString(groupId);
    encoder.writeInt32(generationId);
    encoder.writeString(memberId);
    encoder.writeString(null); // group_instance_id
    return encoder.toBuffer();
  }

  static encodeLeaveGroupRequest(groupId: string, memberId: string): Buffer {
    const encoder = new KafkaEncoder();
    encoder.writeString(groupId);
    encoder.writeString(memberId);
    return encoder.toBuffer();
  }

  static encodeOffsetFetchRequest(groupId: string, topics: { name: string; partitions: number[] }[]): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeString(groupId);
    encoder.writeInt32(topics.length);
    
    for (const topic of topics) {
      encoder.writeString(topic.name);
      encoder.writeInt32(topic.partitions.length);
      for (const partition of topic.partitions) {
        encoder.writeInt32(partition);
      }
    }
    
    return encoder.toBuffer();
  }

  static encodeOffsetCommitRequest(
    groupId: string,
    generationId: number,
    memberId: string,
    topics: { name: string; partitions: { index: number; offset: bigint; metadata: string }[] }[]
  ): Buffer {
    const encoder = new KafkaEncoder();
    
    encoder.writeString(groupId);
    encoder.writeInt32(generationId);
    encoder.writeString(memberId);
    encoder.writeInt32(topics.length);
    
    for (const topic of topics) {
      encoder.writeString(topic.name);
      encoder.writeInt32(topic.partitions.length);
      
      for (const partition of topic.partitions) {
        encoder.writeInt32(partition.index);
        encoder.writeInt64(partition.offset);
        encoder.writeInt32(-1); // committed_leader_epoch
        encoder.writeString(partition.metadata);
      }
    }
    
    return encoder.toBuffer();
  }

  static encodeRecordBatch(
    records: { key: Buffer | null; value: Buffer; headers?: { key: string; value: Buffer }[] }[],
    compression: number = 0
  ): Buffer {
    const recordsEncoder = new KafkaEncoder();
    
    for (let i = 0; i < records.length; i++) {
      const record = records[i];
      const recordEncoder = new KafkaEncoder();
      
      recordEncoder.writeInt8(0); // attributes
      recordEncoder.writeVarLong(0n); // timestamp delta
      recordEncoder.writeVarInt(i); // offset delta
      
      if (record.key === null) {
        recordEncoder.writeVarInt(-1);
      } else {
        recordEncoder.writeVarInt(record.key.length);
        recordEncoder.writeRaw(record.key);
      }
      
      recordEncoder.writeVarInt(record.value.length);
      recordEncoder.writeRaw(record.value);
      
      const headers = record.headers || [];
      recordEncoder.writeVarInt(headers.length);
      for (const header of headers) {
        const keyBytes = Buffer.from(header.key, 'utf8');
        recordEncoder.writeVarInt(keyBytes.length);
        recordEncoder.writeRaw(keyBytes);
        recordEncoder.writeVarInt(header.value.length);
        recordEncoder.writeRaw(header.value);
      }
      
      const recordBuffer = recordEncoder.toBuffer();
      recordsEncoder.writeVarInt(recordBuffer.length);
      recordsEncoder.writeRaw(recordBuffer);
    }
    
    const recordsBuffer = recordsEncoder.toBuffer();
    
    const batchEncoder = new KafkaEncoder();
    batchEncoder.writeInt64(0n); // base_offset
    
    const batchLengthOffset = batchEncoder.length;
    batchEncoder.writeInt32(0); // placeholder for batch_length
    
    batchEncoder.writeInt32(-1); // partition_leader_epoch
    batchEncoder.writeInt8(2); // magic (v2)
    
    const crcOffset = batchEncoder.length;
    batchEncoder.writeInt32(0); // placeholder for crc
    
    const attributesOffset = batchEncoder.length;
    batchEncoder.writeInt16(compression); // attributes
    batchEncoder.writeInt32(records.length - 1); // last_offset_delta
    batchEncoder.writeInt64(BigInt(Date.now())); // first_timestamp
    batchEncoder.writeInt64(BigInt(Date.now())); // max_timestamp
    batchEncoder.writeInt64(-1n); // producer_id
    batchEncoder.writeInt16(-1); // producer_epoch
    batchEncoder.writeInt32(-1); // base_sequence
    batchEncoder.writeInt32(records.length); // records_count
    batchEncoder.writeRaw(recordsBuffer);
    
    const result = batchEncoder.toBuffer();
    const batchLength = result.length - 12; // excluding base_offset and batch_length
    result.writeInt32BE(batchLength, 8);
    
    return result;
  }
}

export class KafkaDecoder {
  private buffer: Buffer;
  private offset: number;

  constructor(buffer: Buffer) {
    this.buffer = buffer;
    this.offset = 0;
  }

  toBuffer(): Buffer {
    return this.buffer.subarray(this.offset);
  }

  readInt8(): number {
    const value = this.buffer.readInt8(this.offset);
    this.offset += 1;
    return value;
  }

  readInt16(): number {
    const value = this.buffer.readInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  readInt32(): number {
    const value = this.buffer.readInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  readInt64(): bigint {
    const value = this.buffer.readBigInt64BE(this.offset);
    this.offset += 8;
    return value;
  }

  readString(): string | null {
    const length = this.readInt16();
    if (length < 0) return null;
    const value = this.buffer.toString('utf8', this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readBytes(): Buffer | null {
    const length = this.readInt32();
    if (length < 0) return null;
    const value = this.buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readVarInt(): number {
    const raw = this.readUVarInt();
    return (raw >>> 1) ^ -(raw & 1);
  }

  readUVarInt(): number {
    let value = 0;
    let shift = 0;
    let byte: number;
    
    do {
      byte = this.readInt8() & 0xff;
      value |= (byte & 0x7f) << shift;
      shift += 7;
    } while ((byte & 0x80) !== 0);
    
    return value;
  }

  readVarLong(): bigint {
    const raw = this.readUVarLong();
    return (raw >> 1n) ^ -(raw & 1n);
  }

  readUVarLong(): bigint {
    let value = 0n;
    let shift = 0n;
    let byte: number;
    
    do {
      byte = this.readInt8() & 0xff;
      value |= BigInt(byte & 0x7f) << shift;
      shift += 7n;
    } while ((byte & 0x80) !== 0);
    
    return value;
  }

  readCompactString(): string | null {
    const length = this.readUVarInt() - 1;
    if (length < 0) return null;
    const value = this.buffer.toString('utf8', this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readCompactBytes(): Buffer | null {
    const length = this.readUVarInt() - 1;
    if (length < 0) return null;
    const value = this.buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readArray<T>(reader: () => T): T[] | null {
    const length = this.readInt32();
    if (length < 0) return null;
    const items: T[] = [];
    for (let i = 0; i < length; i++) {
      items.push(reader());
    }
    return items;
  }

  readCompactArray<T>(reader: () => T): T[] | null {
    const length = this.readUVarInt() - 1;
    if (length < 0) return null;
    const items: T[] = [];
    for (let i = 0; i < length; i++) {
      items.push(reader());
    }
    return items;
  }

  skip(bytes: number): void {
    this.offset += bytes;
  }

  get remaining(): number {
    return this.buffer.length - this.offset;
  }

  get position(): number {
    return this.offset;
  }

  static decodeResponse(data: Buffer): KafkaResponse {
    const decoder = new KafkaDecoder(data);
    const correlationId = decoder.readInt32();
    const payload = data.subarray(4);
    return { correlationId, payload };
  }

  static decodeMetadataResponse(payload: Buffer): { brokers: BrokerMetadata[]; topics: TopicMetadata[] } {
    const decoder = new KafkaDecoder(payload);
    
    const throttleTimeMs = decoder.readInt32();
    
    const brokers: BrokerMetadata[] = [];
    const brokerCount = decoder.readInt32();
    for (let i = 0; i < brokerCount; i++) {
      const nodeId = decoder.readInt32();
      const host = decoder.readString() || '';
      const port = decoder.readInt32();
      decoder.readString(); // rack
      brokers.push({ nodeId, host, port });
    }
    
    decoder.readString(); // cluster_id
    decoder.readInt32(); // controller_id
    
    const topics: TopicMetadata[] = [];
    const topicCount = decoder.readInt32();
    for (let i = 0; i < topicCount; i++) {
      const errorCode = decoder.readInt16();
      const name = decoder.readString() || '';
      decoder.readInt8(); // is_internal
      
      const partitions: PartitionMetadata[] = [];
      const partitionCount = decoder.readInt32();
      for (let j = 0; j < partitionCount; j++) {
        const partitionError = decoder.readInt16();
        const partitionId = decoder.readInt32();
        const leader = decoder.readInt32();
        decoder.readInt32(); // leader_epoch
        
        const replicas = decoder.readArray(() => decoder.readInt32()) || [];
        const isr = decoder.readArray(() => decoder.readInt32()) || [];
        decoder.readArray(() => decoder.readInt32()); // offline_replicas
        
        partitions.push({
          errorCode: partitionError,
          partitionId,
          leader,
          replicas,
          isr,
        });
      }
      
      topics.push({ errorCode, name, partitions });
    }
    
    return { brokers, topics };
  }

  static decodeProduceResponse(payload: Buffer): ProduceResponse {
    const decoder = new KafkaDecoder(payload);
    
    const topics: ProduceResponse['topics'] = [];
    const topicCount = decoder.readInt32();
    
    for (let i = 0; i < topicCount; i++) {
      const name = decoder.readString() || '';
      const partitions: ProduceResponse['topics'][0]['partitions'] = [];
      const partitionCount = decoder.readInt32();
      
      for (let j = 0; j < partitionCount; j++) {
        const partitionIndex = decoder.readInt32();
        const errorCode = decoder.readInt16();
        const baseOffset = decoder.readInt64();
        decoder.readInt64(); // log_append_time
        decoder.readInt64(); // log_start_offset
        
        partitions.push({ partitionIndex, errorCode, baseOffset });
      }
      
      topics.push({ name, partitions });
    }
    
    decoder.readInt32(); // throttle_time_ms
    
    return { topics };
  }

  static decodeFetchResponse(payload: Buffer): FetchResponse {
    const decoder = new KafkaDecoder(payload);
    
    const throttleTimeMs = decoder.readInt32();
    const errorCode = decoder.readInt16();
    decoder.readInt32(); // session_id
    
    const topics: FetchResponse['topics'] = [];
    const topicCount = decoder.readInt32();
    
    for (let i = 0; i < topicCount; i++) {
      const name = decoder.readString() || '';
      const partitions: FetchResponse['topics'][0]['partitions'] = [];
      const partitionCount = decoder.readInt32();
      
      for (let j = 0; j < partitionCount; j++) {
        const partitionIndex = decoder.readInt32();
        const partitionErrorCode = decoder.readInt16();
        const highWatermark = decoder.readInt64();
        decoder.readInt64(); // last_stable_offset
        decoder.readInt64(); // log_start_offset
        decoder.readArray(() => {
          decoder.readInt64(); // aborted_producer_id
          decoder.readInt64(); // first_offset
          return null;
        });
        decoder.readInt32(); // preferred_read_replica
        
        const recordsBytes = decoder.readBytes();
        const records: RecordBatch[] = [];
        
        if (recordsBytes && recordsBytes.length > 0) {
          try {
            const batch = this.decodeRecordBatch(recordsBytes);
            if (batch) records.push(batch);
          } catch {}
        }
        
        partitions.push({
          partitionIndex,
          errorCode: partitionErrorCode,
          highWatermark,
          records,
        });
      }
      
      topics.push({ name, partitions });
    }
    
    return { throttleTimeMs, topics };
  }

  static decodeRecordBatch(data: Buffer): RecordBatch | null {
    if (data.length < 61) return null;
    
    const decoder = new KafkaDecoder(data);
    
    const baseOffset = decoder.readInt64();
    const batchLength = decoder.readInt32();
    decoder.readInt32(); // partition_leader_epoch
    const magic = decoder.readInt8();
    
    if (magic !== 2) return null;
    
    decoder.readInt32(); // crc
    const attributes = decoder.readInt16();
    decoder.readInt32(); // last_offset_delta
    const firstTimestamp = decoder.readInt64();
    decoder.readInt64(); // max_timestamp
    decoder.readInt64(); // producer_id
    decoder.readInt16(); // producer_epoch
    decoder.readInt32(); // base_sequence
    const recordsCount = decoder.readInt32();
    
    const records: KafkaRecord[] = [];
    
    for (let i = 0; i < recordsCount; i++) {
      try {
        const recordLength = decoder.readVarInt();
        const recordStart = decoder.position;
        
        decoder.readInt8(); // attributes
        const timestampDelta = decoder.readVarLong();
        const offsetDelta = decoder.readVarInt();
        
        const keyLength = decoder.readVarInt();
        const key = keyLength >= 0 ? data.subarray(decoder.position, decoder.position + keyLength) : null;
        if (keyLength >= 0) decoder.skip(keyLength);
        
        const valueLength = decoder.readVarInt();
        const value = data.subarray(decoder.position, decoder.position + valueLength);
        decoder.skip(valueLength);
        
        const headersCount = decoder.readVarInt();
        const headers: { key: string; value: Buffer }[] = [];
        
        for (let h = 0; h < headersCount; h++) {
          const headerKeyLength = decoder.readVarInt();
          const headerKey = data.toString('utf8', decoder.position, decoder.position + headerKeyLength);
          decoder.skip(headerKeyLength);
          
          const headerValueLength = decoder.readVarInt();
          const headerValue = data.subarray(decoder.position, decoder.position + headerValueLength);
          decoder.skip(headerValueLength);
          
          headers.push({ key: headerKey, value: headerValue });
        }
        
        records.push({
          offset: baseOffset + BigInt(offsetDelta),
          key,
          value,
          headers,
          timestamp: firstTimestamp + timestampDelta,
        });
      } catch {
        break;
      }
    }
    
    return { baseOffset, records };
  }

  static decodeFindCoordinatorResponse(payload: Buffer): { errorCode: number; nodeId: number; host: string; port: number } {
    const decoder = new KafkaDecoder(payload);
    decoder.readInt32(); // throttle_time_ms
    const errorCode = decoder.readInt16();
    decoder.readString(); // error_message
    const nodeId = decoder.readInt32();
    const host = decoder.readString() || '';
    const port = decoder.readInt32();
    return { errorCode, nodeId, host, port };
  }

  static decodeJoinGroupResponse(payload: Buffer): {
    errorCode: number;
    generationId: number;
    protocolName: string;
    leader: string;
    memberId: string;
    members: { memberId: string; metadata: Buffer }[];
  } {
    const decoder = new KafkaDecoder(payload);
    decoder.readInt32(); // throttle_time_ms
    const errorCode = decoder.readInt16();
    const generationId = decoder.readInt32();
    const protocolName = decoder.readString() || '';
    const leader = decoder.readString() || '';
    const memberId = decoder.readString() || '';
    
    const members: { memberId: string; metadata: Buffer }[] = [];
    const memberCount = decoder.readInt32();
    for (let i = 0; i < memberCount; i++) {
      const mid = decoder.readString() || '';
      decoder.readString(); // group_instance_id
      const metadata = decoder.readBytes() || Buffer.alloc(0);
      members.push({ memberId: mid, metadata });
    }
    
    return { errorCode, generationId, protocolName, leader, memberId, members };
  }

  static decodeSyncGroupResponse(payload: Buffer): { errorCode: number; assignment: Buffer } {
    const decoder = new KafkaDecoder(payload);
    decoder.readInt32(); // throttle_time_ms
    const errorCode = decoder.readInt16();
    const assignment = decoder.readBytes() || Buffer.alloc(0);
    return { errorCode, assignment };
  }

  static decodeHeartbeatResponse(payload: Buffer): { errorCode: number } {
    const decoder = new KafkaDecoder(payload);
    decoder.readInt32(); // throttle_time_ms
    const errorCode = decoder.readInt16();
    return { errorCode };
  }

  static decodeOffsetFetchResponse(payload: Buffer): { 
    topics: { name: string; partitions: { index: number; offset: bigint; metadata: string; errorCode: number }[] }[] 
  } {
    const decoder = new KafkaDecoder(payload);
    decoder.readInt32(); // throttle_time_ms
    
    const topics: { name: string; partitions: { index: number; offset: bigint; metadata: string; errorCode: number }[] }[] = [];
    const topicCount = decoder.readInt32();
    
    for (let i = 0; i < topicCount; i++) {
      const name = decoder.readString() || '';
      const partitions: { index: number; offset: bigint; metadata: string; errorCode: number }[] = [];
      const partitionCount = decoder.readInt32();
      
      for (let j = 0; j < partitionCount; j++) {
        const index = decoder.readInt32();
        const offset = decoder.readInt64();
        decoder.readInt32(); // committed_leader_epoch
        const metadata = decoder.readString() || '';
        const errorCode = decoder.readInt16();
        partitions.push({ index, offset, metadata, errorCode });
      }
      
      topics.push({ name, partitions });
    }
    
    return { topics };
  }
}
