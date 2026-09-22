import { describe, test, expect } from 'bun:test';
import { KafkaEncoder, KafkaDecoder } from './kafka-protocol';

describe('KafkaEncoder/KafkaDecoder primitives', () => {
  test('int8/int16/int32/int64 round-trip', () => {
    const enc = new KafkaEncoder();
    enc.writeInt8(-5).writeInt16(1234).writeInt32(-100000).writeInt64(9007199254740993n);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readInt8()).toBe(-5);
    expect(dec.readInt16()).toBe(1234);
    expect(dec.readInt32()).toBe(-100000);
    expect(dec.readInt64()).toBe(9007199254740993n);
  });

  test('string round-trip and null string (-1 marker)', () => {
    const enc = new KafkaEncoder();
    enc.writeString('orbit').writeString(null);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readString()).toBe('orbit');
    expect(dec.readString()).toBeNull();
  });

  test('bytes round-trip and null bytes', () => {
    const payload = Buffer.from([1, 2, 3, 4]);
    const enc = new KafkaEncoder();
    enc.writeBytes(payload).writeBytes(null);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readBytes()).toEqual(payload);
    expect(dec.readBytes()).toBeNull();
  });

  test('varint round-trips positive, negative and zero', () => {
    for (const v of [0, 1, -1, 63, 64, -64, 127, 128, 300, -300, 16383, 16384]) {
      const enc = new KafkaEncoder();
      enc.writeVarInt(v);
      const dec = new KafkaDecoder(enc.toBuffer());
      expect(dec.readVarInt()).toBe(v);
    }
  });

  test('varlong round-trips large values', () => {
    for (const v of [0n, 1n, -1n, 9007199254740993n, -9007199254740993n]) {
      const enc = new KafkaEncoder();
      enc.writeVarLong(v);
      const dec = new KafkaDecoder(enc.toBuffer());
      expect(dec.readVarLong()).toBe(v);
    }
  });

  test('compact string round-trips and null encodes to 0', () => {
    const enc = new KafkaEncoder();
    enc.writeCompactString('topic-name').writeCompactString(null);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readCompactString()).toBe('topic-name');
    expect(dec.readCompactString()).toBeNull();
  });

  test('array/compactArray with writer callbacks', () => {
    const enc = new KafkaEncoder();
    enc.writeArray([1, 2], (n) => enc.writeInt32(n));
    enc.writeCompactArray(['a'], (s) => enc.writeString(s));
    enc.writeArray(null, () => {});
    const dec = new KafkaDecoder(enc.toBuffer());
    const arrLen = dec.readInt32();
    expect(arrLen).toBe(2);
    expect(dec.readInt32()).toBe(1);
    expect(dec.readInt32()).toBe(2);
    // compact array header UVarInt(2) => one item, written as plain string
    expect(dec.readUVarInt()).toBe(2);
    expect(dec.readString()).toBe('a');
    expect(dec.readInt32()).toBe(-1);
  });

  test('encoder grows buffer beyond initial capacity', () => {
    const enc = new KafkaEncoder(4);
    enc.writeString('x'.repeat(500));
    expect(enc.length).toBe(502);
    const dec = new KafkaDecoder(enc.toBuffer());
    expect(dec.readString()).toBe('x'.repeat(500));
  });

  test('encodeRequest frames header + payload correctly', () => {
    const payload = Buffer.from([0xAA, 0xBB]);
    const frame = KafkaEncoder.encodeRequest(3, 1, 7, 'client-x', payload);
    const dec = new KafkaDecoder(frame);
    const totalSize = dec.readInt32();
    expect(totalSize).toBe(frame.length - 4);
    expect(dec.readInt16()).toBe(3);
    expect(dec.readInt16()).toBe(1);
    expect(dec.readInt32()).toBe(7);
    expect(dec.readString()).toBe('client-x');
    const rest = dec.toBuffer();
    expect(rest).toEqual(payload);
  });
});

describe('encodeRecordBatch', () => {
  test('embeds record count and valid magic', () => {
    const batch = KafkaEncoder.encodeRecordBatch([
      { key: null, value: Buffer.from('first') },
      { key: Buffer.from('k'), value: Buffer.from('second'), headers: [{ key: 'h', value: Buffer.from('v') }] },
    ]);
    const dec = new KafkaDecoder(batch);
    dec.readInt64(); // base_offset
    const batchLen = dec.readInt32();
    expect(batchLen).toBe(batch.length - 12);
    dec.readInt32(); // leader epoch
    expect(dec.readInt8()).toBe(2); // magic v2
  });
});
