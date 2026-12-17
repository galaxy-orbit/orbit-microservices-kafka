import { describe, test, expect } from 'bun:test';
import {
  KafkaEncoder,
  KafkaDecoder,
  API_PRODUCE,
  API_FETCH,
  API_METADATA,
  API_FIND_COORDINATOR,
  API_JOIN_GROUP,
  API_SYNC_GROUP,
  API_HEARTBEAT,
  API_LEAVE_GROUP,
  API_OFFSET_FETCH,
  API_OFFSET_COMMIT,
  ERROR_NONE,
  ERROR_UNKNOWN_TOPIC_OR_PARTITION,
  ERROR_NOT_LEADER,
  ERROR_OFFSET_OUT_OF_RANGE,
  ERROR_REBALANCE_IN_PROGRESS,
} from './kafka-protocol';

/** Helpers for assembling Kafka wire payloads used by the response decoders. */
class PayloadBuilder {
  private enc = new KafkaEncoder();

  int8(v: number) { this.enc.writeInt8(v); return this; }
  int16(v: number) { this.enc.writeInt16(v); return this; }
  int32(v: number) { this.enc.writeInt32(v); return this; }
  int64(v: bigint) { this.enc.writeInt64(v); return this; }
  string(v: string | null) { this.enc.writeString(v); return this; }
  bytes(v: Buffer | null) { this.enc.writeBytes(v); return this; }
  raw(v: Buffer) { this.enc.writeRaw(v); return this; }
  build(): Buffer { return this.enc.toBuffer(); }
}

describe('KafkaEncoder — low-level primitives and capacity', () => {
  test('writeNullableString maps null/undefined to -1 and strings normally', () => {
    const enc = new KafkaEncoder();
    enc.writeNullableString(null).writeNullableString(undefined).writeNullableString('ok');
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readString()).toBeNull();
    expect(dec.readString()).toBeNull();
    expect(dec.readString()).toBe('ok');
  });

  test('compact bytes round-trip including empty and unicode payloads', () => {
    const enc = new KafkaEncoder();
    const data = Buffer.from([0, 1, 2, 255]);
    enc.writeCompactBytes(data).writeCompactBytes(Buffer.alloc(0)).writeCompactBytes(null);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readCompactBytes()).toEqual(data);
    expect(dec.readCompactBytes()).toEqual(Buffer.alloc(0));
    expect(dec.readCompactBytes()).toBeNull();
  });

  test('varint / varlong boundary values and unsigned helpers', () => {
    for (const v of [0, 1, 2, 127, 128, 16383, 16384, 2 ** 20, 2 ** 28, -1, -64, -128, -16384]) {
      const enc = new KafkaEncoder(2);
      enc.writeVarInt(v);
      const dec = new KafkaDecoder(enc.toBuffer());
      expect(dec.readVarInt()).toBe(v);
    }
    for (const v of [0n, 1n, 127n, 128n, 16383n, 16384n, -1n, -64n, 1n << 40n, -(1n << 40n)]) {
      const enc = new KafkaEncoder(2);
      enc.writeVarLong(v);
      const dec = new KafkaDecoder(enc.toBuffer());
      expect(dec.readVarLong()).toBe(v);
    }
    const enc = new KafkaEncoder();
    enc.writeUVarInt(300);
    expect(new KafkaDecoder(enc.toBuffer()).readUVarInt()).toBe(300);
    const encL = new KafkaEncoder();
    encL.writeUVarLong(1n << 45n);
    expect(new KafkaDecoder(encL.toBuffer()).readUVarLong()).toBe(1n << 45n);
  });

  test('encoder grows across many writes and tracks length accurately', () => {
    const enc = new KafkaEncoder(8);
    for (let i = 0; i < 100; i++) enc.writeInt32(i);
    expect(enc.length).toBe(400);
    const dec = new KafkaDecoder(enc.toBuffer());
    for (let i = 0; i < 100; i++) expect(dec.readInt32()).toBe(i);
    expect(dec.remaining).toBe(0);
  });

  test('writeString with multi-byte utf8 encodes byte length, not char length', () => {
    const enc = new KafkaEncoder();
    const text = 'héllo-世界';
    enc.writeString(text);
    expect(enc.toBuffer().readInt16BE(0)).toBe(Buffer.byteLength(text, 'utf8'));
    expect(new KafkaDecoder(enc.toBuffer()).readString()).toBe(text);
  });
});

describe('KafkaDecoder — collection readers', () => {
  test('readCompactArray returns null for empty marker and decodes entries', () => {
    const enc = new KafkaEncoder();
    enc.writeCompactArray(['a', 'b'], (s) => enc.writeString(s));
    enc.writeCompactArray(null, () => {});
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readCompactArray(() => dec.readString())).toEqual(['a', 'b']);
    expect(dec.readCompactArray(() => dec.readString())).toBeNull();
  });

  test('readArray returns null for -1 and empty array for 0', () => {
    const enc = new KafkaEncoder();
    enc.writeArray<number>([1, 2, 3], (n) => enc.writeInt32(n));
    enc.writeArray<number>([], (n) => enc.writeInt32(n));
    enc.writeArray<number>(null, (n) => enc.writeInt32(n));
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readArray(() => dec.readInt32())).toEqual([1, 2, 3]);
    expect(dec.readArray(() => dec.readInt32())).toEqual([]);
    expect(dec.readArray(() => dec.readInt32())).toBeNull();
  });

  test('skip, position, and remaining track consumption', () => {
    const dec = new KafkaDecoder(Buffer.from([1, 2, 3, 4, 5, 6]));
    expect(dec.position).toBe(0);
    expect(dec.remaining).toBe(6);
    dec.skip(2);
    expect(dec.readInt32()).toBe(0x03040506);
    expect(dec.position).toBe(6);
    expect(dec.remaining).toBe(0);
    expect(dec.toBuffer()).toHaveLength(0);
  });

  test('decodeResponse splits correlation id and payload', () => {
    const payload = Buffer.from([9, 8, 7]);
    const frame = new KafkaEncoder().writeInt32(42).writeRaw(payload).toBuffer();
    const res = KafkaDecoder.decodeResponse(frame);
    expect(res.correlationId).toBe(42);
    expect(res.payload).toEqual(payload);
  });
});

describe('KafkaEncoder — request builders', () => {
  test('encodeMetadataRequest with explicit topics and with null (all topics)', () => {
    const withTopics = new KafkaDecoder(KafkaEncoder.encodeMetadataRequest(['a', 'b'], true));
    expect(withTopics.readInt32()).toBe(2);
    expect(withTopics.readString()).toBe('a');
    expect(withTopics.readString()).toBe('b');
    expect(withTopics.readInt8()).toBe(1);

    const all = new KafkaDecoder(KafkaEncoder.encodeMetadataRequest(null, false));
    expect(all.readInt32()).toBe(-1);
    expect(all.readInt8()).toBe(0);
  });

  test('encodeProduceRequest layout', () => {
    const records = Buffer.from([1, 2]);
    const buf = KafkaEncoder.encodeProduceRequest(1, 3000, [{
      name: 'orders',
      partitions: [{ index: 2, records }],
    }]);
    const dec = new KafkaDecoder(buf);
    expect(dec.readInt16()).toBe(1);
    expect(dec.readInt32()).toBe(3000);
    expect(dec.readInt32()).toBe(1);
    expect(dec.readString()).toBe('orders');
    expect(dec.readInt32()).toBe(1);
    expect(dec.readInt32()).toBe(2);
    expect(dec.readBytes()).toEqual(records);
    expect(dec.remaining).toBe(0);
  });

  test('encodeFetchRequest layout', () => {
    const buf = KafkaEncoder.encodeFetchRequest(
      1, 500, 1, 1024, 0,
      [{ name: 'orders', partitions: [{ index: 0, fetchOffset: 17n, maxBytes: 2048 }] }]
    );
    const dec = new KafkaDecoder(buf);
    expect(dec.readInt32()).toBe(1); // replica id
    expect(dec.readInt32()).toBe(500); // max wait
    expect(dec.readInt32()).toBe(1); // min bytes
    expect(dec.readInt32()).toBe(1024); // max bytes
    expect(dec.readInt8()).toBe(0); // isolation
    expect(dec.readInt32()).toBe(0); // session id
    expect(dec.readInt32()).toBe(-1); // session epoch
    expect(dec.readInt32()).toBe(1); // topic count
    expect(dec.readString()).toBe('orders');
    expect(dec.readInt32()).toBe(1); // partition count
    expect(dec.readInt32()).toBe(0); // partition index
    expect(dec.readInt32()).toBe(-1); // current leader epoch
    expect(dec.readInt64()).toBe(17n);
    expect(dec.readInt32()).toBe(-1); // log start offset
    expect(dec.readInt32()).toBe(2048);
    expect(dec.readInt32()).toBe(0); // forgotten topics
    expect(dec.readString()).toBe(''); // rack id
    expect(dec.remaining).toBe(0);
  });

  test('encodeFindCoordinatorRequest / Heartbeat / LeaveGroup layouts', () => {
    const fc = new KafkaDecoder(KafkaEncoder.encodeFindCoordinatorRequest('group-1', 0));
    expect(fc.readString()).toBe('group-1');
    expect(fc.readInt8()).toBe(0);

    const hb = new KafkaDecoder(KafkaEncoder.encodeHeartbeatRequest('g', 5, 'm-1'));
    expect(hb.readString()).toBe('g');
    expect(hb.readInt32()).toBe(5);
    expect(hb.readString()).toBe('m-1');
    expect(hb.readString()).toBeNull();

    const lv = new KafkaDecoder(KafkaEncoder.encodeLeaveGroupRequest('g', 'm-1'));
    expect(lv.readString()).toBe('g');
    expect(lv.readString()).toBe('m-1');
  });

  test('encodeJoinGroupRequest / SyncGroup layouts', () => {
    const meta = Buffer.from('meta');
    const join = new KafkaDecoder(KafkaEncoder.encodeJoinGroupRequest(
      'g', 30000, 60000, 'm1', 'consumer', [{ name: 'range', metadata: meta }, { name: 'roundrobin', metadata: Buffer.alloc(0) }]
    ));
    expect(join.readString()).toBe('g');
    expect(join.readInt32()).toBe(30000);
    expect(join.readInt32()).toBe(60000);
    expect(join.readString()).toBe('m1');
    expect(join.readString()).toBeNull();
    expect(join.readString()).toBe('consumer');
    expect(join.readInt32()).toBe(2);
    expect(join.readString()).toBe('range');
    expect(join.readBytes()).toEqual(meta);
    expect(join.readString()).toBe('roundrobin');
    expect(join.readBytes()).toEqual(Buffer.alloc(0));
    expect(join.remaining).toBe(0);

    const assign = Buffer.from([7]);
    const sync = new KafkaDecoder(KafkaEncoder.encodeSyncGroupRequest(
      'g', 3, 'm1', [{ memberId: 'm1', assignment: assign }, { memberId: 'm2', assignment: Buffer.alloc(0) }]
    ));
    expect(sync.readString()).toBe('g');
    expect(sync.readInt32()).toBe(3);
    expect(sync.readString()).toBe('m1');
    expect(sync.readString()).toBeNull();
    expect(sync.readInt32()).toBe(2);
    expect(sync.readString()).toBe('m1');
    expect(sync.readBytes()).toEqual(assign);
    expect(sync.readString()).toBe('m2');
    expect(sync.readBytes()).toEqual(Buffer.alloc(0));
    expect(sync.remaining).toBe(0);
  });

  test('encodeOffsetFetchRequest / CommitRequest layouts', () => {
    const of = new KafkaDecoder(KafkaEncoder.encodeOffsetFetchRequest('g', [
      { name: 'a', partitions: [0, 2] },
      { name: 'b', partitions: [1] },
    ]));
    expect(of.readString()).toBe('g');
    expect(of.readInt32()).toBe(2);
    expect(of.readString()).toBe('a');
    expect(of.readInt32()).toBe(2);
    expect(of.readInt32()).toBe(0);
    expect(of.readInt32()).toBe(2);
    expect(of.readString()).toBe('b');
    expect(of.readInt32()).toBe(1);
    expect(of.readInt32()).toBe(1);
    expect(of.remaining).toBe(0);

    const oc = new KafkaDecoder(KafkaEncoder.encodeOffsetCommitRequest('g', 9, 'm1', [
      { name: 'orders', partitions: [{ index: 1, offset: 123n, metadata: 'meta' }] },
    ]));
    expect(oc.readString()).toBe('g');
    expect(oc.readInt32()).toBe(9);
    expect(oc.readString()).toBe('m1');
    expect(oc.readInt32()).toBe(1);
    expect(oc.readString()).toBe('orders');
    expect(oc.readInt32()).toBe(1);
    expect(oc.readInt32()).toBe(1);
    expect(oc.readInt64()).toBe(123n);
    expect(oc.readInt32()).toBe(-1);
    expect(oc.readString()).toBe('meta');
    expect(oc.remaining).toBe(0);
  });
});

describe('encodeRecordBatch / decodeRecordBatch round-trip', () => {
  test('encodes and decodes records with keys, values, headers, and deltas', () => {
    const batch = KafkaEncoder.encodeRecordBatch([
      { key: null, value: Buffer.from('first') },
      {
        key: Buffer.from('k1'),
        value: Buffer.from('second'),
        headers: [
          { key: 'trace', value: Buffer.from('abc') },
          { key: 'retry', value: Buffer.from('2') },
        ],
      },
      { key: Buffer.from('k3'), value: Buffer.from('third'), headers: [] },
    ]);

    const decoded = KafkaDecoder.decodeRecordBatch(batch)!;
    expect(decoded).not.toBeNull();
    expect(decoded.baseOffset).toBe(0n);
    expect(decoded.records).toHaveLength(3);

    expect(decoded.records[0].offset).toBe(0n);
    expect(decoded.records[0].key).toBeNull();
    expect(decoded.records[0].value.toString()).toBe('first');
    expect(decoded.records[0].headers).toEqual([]);

    expect(decoded.records[1].offset).toBe(1n);
    expect(decoded.records[1].key?.toString()).toBe('k1');
    expect(decoded.records[1].value.toString()).toBe('second');
    expect(decoded.records[1].headers.map((h) => [h.key, h.value.toString()])).toEqual([
      ['trace', 'abc'],
      ['retry', '2'],
    ]);

    expect(decoded.records[2].offset).toBe(2n);
    expect(decoded.records[2].value.toString()).toBe('third');
    expect(decoded.records[2].timestamp).toBeGreaterThan(0n);
  });

  test('returns null for truncated batches or non-v2 magic', () => {
    expect(KafkaDecoder.decodeRecordBatch(Buffer.alloc(10))).toBeNull();
    const valid = KafkaEncoder.encodeRecordBatch([{ key: null, value: Buffer.from('x') }]);
    const wrongMagic = Buffer.from(valid);
    // magic lives at byte 16 (base_offset 8 + batch_length 4 + leader_epoch 4)
    wrongMagic[16] = 1;
    expect(KafkaDecoder.decodeRecordBatch(wrongMagic)).toBeNull();
  });

  test('malformed records stop decoding without throwing', () => {
    const valid = KafkaEncoder.encodeRecordBatch([{ key: null, value: Buffer.from('x') }]);
    // Truncate the record section so the record decoder breaks early.
    const truncated = valid.subarray(0, valid.length - 2);
    const decoded = KafkaDecoder.decodeRecordBatch(truncated);
    expect(decoded).not.toBeNull();
    expect(decoded!.records).toHaveLength(0);
  });

  test('empty record list still produces a valid batch', () => {
    const batch = KafkaEncoder.encodeRecordBatch([]);
    const decoded = KafkaDecoder.decodeRecordBatch(batch);
    expect(decoded).not.toBeNull();
    expect(decoded!.records).toEqual([]);
  });
});

describe('KafkaDecoder — response decoders', () => {
  test('decodeMetadataResponse parses brokers and topics', () => {
    const payload = new PayloadBuilder()
      .int32(0) // throttle
      .int32(1) // broker count
      .int32(1).string('broker-1').int32(9092).string(null) // rack
      .string('cluster-a').int32(1)
      .int32(2) // topic count
      // topic 1
      .int16(ERROR_NONE).string('orders').int8(0)
      .int32(2)
      .int16(0).int32(0).int32(1).int32(5)
      .int32(2).int32(1).int32(2) // replicas
      .int32(1).int32(1) // isr
      .int32(0) // offline replicas
      .int16(0).int32(1).int32(2).int32(6)
      .int32(1).int32(2)
      .int32(1).int32(2)
      .int32(1).int32(3)
      // topic 2
      .int16(ERROR_UNKNOWN_TOPIC_OR_PARTITION).string('missing').int8(1)
      .int32(0)
      .build();

    const meta = KafkaDecoder.decodeMetadataResponse(payload);
    expect(meta.brokers).toEqual([{ nodeId: 1, host: 'broker-1', port: 9092 }]);
    expect(meta.topics).toHaveLength(2);
    expect(meta.topics[0]).toEqual({
      errorCode: ERROR_NONE,
      name: 'orders',
      partitions: [
        { errorCode: 0, partitionId: 0, leader: 1, replicas: [1, 2], isr: [1] },
        { errorCode: 0, partitionId: 1, leader: 2, replicas: [2], isr: [2] },
      ],
    });
    expect(meta.topics[1]).toEqual({
      errorCode: 3,
      name: 'missing',
      partitions: [],
    });
  });

  test('decodeProduceResponse parses per-partition results', () => {
    const payload = new PayloadBuilder()
      .int32(1)
      .string('orders')
      .int32(2)
      .int32(0).int16(ERROR_NONE).int64(100n).int64(-1n).int64(0n)
      .int32(1).int16(ERROR_NOT_LEADER).int64(-1n).int64(-1n).int64(-1n)
      .int32(12) // throttle
      .build();

    const res = KafkaDecoder.decodeProduceResponse(payload);
    expect(res.topics).toEqual([{
      name: 'orders',
      partitions: [
        { partitionIndex: 0, errorCode: ERROR_NONE, baseOffset: 100n },
        { partitionIndex: 1, errorCode: ERROR_NOT_LEADER, baseOffset: -1n },
      ],
    }]);
  });

  test('decodeFetchResponse parses partitions with decoded record batch and empty records', () => {
    const batch = KafkaEncoder.encodeRecordBatch([
      { key: null, value: Buffer.from('hello') },
    ]);
    const payload = new PayloadBuilder()
      .int32(5) // throttle
      .int16(ERROR_NONE)
      .int32(99) // session id
      .int32(1) // topic count
      .string('orders')
      .int32(2)
      // partition 0 with a record batch
      .int32(0).int16(0).int64(10n).int64(10n).int64(0n)
      .int32(0) // aborted transactions array (length 0)
      .int32(-1) // preferred read replica
      .bytes(batch)
      // partition 1 with no records
      .int32(1).int16(ERROR_OFFSET_OUT_OF_RANGE).int64(-1n).int64(-1n).int64(0n)
      .int32(0)
      .int32(-1)
      .bytes(Buffer.alloc(0))
      .build();

    const res = KafkaDecoder.decodeFetchResponse(payload);
    expect(res.throttleTimeMs).toBe(5);
    expect(res.topics).toHaveLength(1);
    const [p0, p1] = res.topics[0].partitions;
    expect(p0.partitionIndex).toBe(0);
    expect(p0.highWatermark).toBe(10n);
    expect(p0.records).toHaveLength(1);
    expect(p0.records[0].records[0].value.toString()).toBe('hello');
    expect(p1.errorCode).toBe(ERROR_OFFSET_OUT_OF_RANGE);
    expect(p1.records).toEqual([]);
  });

  test('decodeFetchResponse tolerates corrupt record bytes', () => {
    const payload = new PayloadBuilder()
      .int32(0).int16(0).int32(0)
      .int32(1).string('t').int32(1)
      .int32(0).int16(0).int64(0n).int64(0n).int64(0n)
      .int32(0).int32(-1)
      .bytes(Buffer.from([1, 2, 3, 4, 5]))
      .build();
    const res = KafkaDecoder.decodeFetchResponse(payload);
    expect(res.topics[0].partitions[0].records).toEqual([]);
  });

  test('decodeFindCoordinatorResponse', () => {
    const payload = new PayloadBuilder()
      .int32(0).int16(0).string(null).int32(7).string('coord').int32(9093).build();
    expect(KafkaDecoder.decodeFindCoordinatorResponse(payload)).toEqual({
      errorCode: 0,
      nodeId: 7,
      host: 'coord',
      port: 9093,
    });
  });

  test('decodeJoinGroupResponse parses members and null metadata', () => {
    const payload = new PayloadBuilder()
      .int32(0).int16(0).int32(4).string('range').string('m1').string('m1')
      .int32(2)
      .string('m1').string(null).bytes(Buffer.from('meta-1'))
      .string('m2').string('inst').bytes(null)
      .build();
    const res = KafkaDecoder.decodeJoinGroupResponse(payload);
    expect(res).toEqual({
      errorCode: 0,
      generationId: 4,
      protocolName: 'range',
      leader: 'm1',
      memberId: 'm1',
      members: [
        { memberId: 'm1', metadata: Buffer.from('meta-1') },
        { memberId: 'm2', metadata: Buffer.alloc(0) },
      ],
    });
  });

  test('decodeSyncGroupResponse, HeartbeatResponse, OffsetFetchResponse', () => {
    const sync = new PayloadBuilder().int32(0).int16(0).bytes(Buffer.from('assign')).build();
    expect(KafkaDecoder.decodeSyncGroupResponse(sync)).toEqual({
      errorCode: 0,
      assignment: Buffer.from('assign'),
    });
    const syncNull = new PayloadBuilder().int32(0).int16(ERROR_REBALANCE_IN_PROGRESS).bytes(null).build();
    expect(KafkaDecoder.decodeSyncGroupResponse(syncNull)).toEqual({
      errorCode: ERROR_REBALANCE_IN_PROGRESS,
      assignment: Buffer.alloc(0),
    });

    const hb = new PayloadBuilder().int32(0).int16(0).build();
    expect(KafkaDecoder.decodeHeartbeatResponse(hb)).toEqual({ errorCode: 0 });

    const of = new PayloadBuilder()
      .int32(0).int32(1).string('orders').int32(2)
      .int32(0).int64(42n).int32(-1).string('meta-a').int16(0)
      .int32(1).int64(-1n).int32(-1).string(null).int16(ERROR_UNKNOWN_TOPIC_OR_PARTITION)
      .build();
    expect(KafkaDecoder.decodeOffsetFetchResponse(of)).toEqual({
      topics: [{
        name: 'orders',
        partitions: [
          { index: 0, offset: 42n, metadata: 'meta-a', errorCode: 0 },
          { index: 1, offset: -1n, metadata: '', errorCode: 3 },
        ],
      }],
    });
  });
});

describe('Kafka protocol constants', () => {
  test('api keys and error codes have the documented values', () => {
    expect(API_PRODUCE).toBe(0);
    expect(API_FETCH).toBe(1);
    expect(API_METADATA).toBe(3);
    expect(API_OFFSET_COMMIT).toBe(8);
    expect(API_OFFSET_FETCH).toBe(9);
    expect(API_FIND_COORDINATOR).toBe(10);
    expect(API_JOIN_GROUP).toBe(11);
    expect(API_HEARTBEAT).toBe(12);
    expect(API_LEAVE_GROUP).toBe(13);
    expect(API_SYNC_GROUP).toBe(14);
    expect(ERROR_NONE).toBe(0);
    expect(ERROR_UNKNOWN_TOPIC_OR_PARTITION).toBe(3);
  });
});
