import { describe, test, expect, afterEach, spyOn } from 'bun:test';
import { KafkaConnection } from './kafka-connection';
import { KafkaClient } from './kafka-client';
import { KafkaServer } from './kafka-server';
import {
  KafkaEncoder, KafkaDecoder, API_METADATA, API_PRODUCE, API_FETCH,
  API_FIND_COORDINATOR, API_JOIN_GROUP, API_SYNC_GROUP, API_HEARTBEAT,
  API_LEAVE_GROUP, API_OFFSET_FETCH, API_OFFSET_COMMIT, ERROR_REBALANCE_IN_PROGRESS,
} from './kafka-protocol';

// ---------------------------------------------------------------------------
// Minimal in-memory Kafka broker wire helpers for KafkaConnection.
// ---------------------------------------------------------------------------

interface FakeSocket {
  writes: Buffer[];
  ended: boolean;
  write(buf: Buffer): void;
  end(): void;
}

function makeSocket(responder: (apiKey: number, correlationId: number, request: Buffer) => Buffer | null): FakeSocket {
  const sock: FakeSocket = {
    writes: [],
    ended: false,
    write(buf: Buffer) {
      const copy = Buffer.from(buf);
      sock.writes.push(copy);
      const apiKey = copy.readInt16BE(4);
      const correlationId = copy.readInt32BE(8);
      const payload = responder(apiKey, correlationId, copy);
      if (payload) {
        const body = Buffer.concat([Buffer.alloc(4), payload]);
        body.writeInt32BE(correlationId, 0);
        const frame = Buffer.concat([Buffer.alloc(4), body]);
        frame.writeInt32BE(body.length, 0);
        setTimeout(() => (sock as any).onData?.(frame), 0);
      }
    },
    end() { sock.ended = true; },
  };
  return sock;
}

function metadataPayload(brokers: Array<{ nodeId: number; host: string; port: number }>, topics: Array<{ name: string; errorCode?: number; partitions: number[] }>) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0); // throttle
  enc.writeInt32(brokers.length);
  for (const b of brokers) {
    enc.writeInt32(b.nodeId);
    enc.writeString(b.host);
    enc.writeInt32(b.port);
    enc.writeString(''); // rack
  }
  enc.writeString('cluster-1');
  enc.writeInt32(brokers[0]?.nodeId ?? 0);
  enc.writeInt32(topics.length);
  for (const t of topics) {
    enc.writeInt16(t.errorCode ?? 0);
    enc.writeString(t.name);
    enc.writeInt8(0);
    enc.writeInt32(t.partitions.length);
    for (const p of t.partitions) {
      enc.writeInt16(0);
      enc.writeInt32(p);
      enc.writeInt32(brokers[0]?.nodeId ?? 0);
      enc.writeInt32(0);
      enc.writeArray([brokers[0]?.nodeId ?? 0], (x) => enc.writeInt32(x));
      enc.writeArray([brokers[0]?.nodeId ?? 0], (x) => enc.writeInt32(x));
      enc.writeArray([], (x: number) => enc.writeInt32(x));
    }
  }
  return enc.toBuffer();
}

function producePayload(errorCode = 0, baseOffset = 7n) {
  const enc = new KafkaEncoder();
  enc.writeInt32(1); // topic count
  enc.writeString('t');
  enc.writeInt32(1); // partition count
  enc.writeInt32(0); // partition index
  enc.writeInt16(errorCode);
  enc.writeInt64(baseOffset);
  enc.writeInt64(-1n);
  enc.writeInt64(0n);
  enc.writeInt32(0); // throttle
  return enc.toBuffer();
}

function fetchPayload(recordsBytes: Buffer | null, errorCode = 0) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0); // throttle
  enc.writeInt16(errorCode);
  enc.writeInt32(0); // session
  enc.writeInt32(1); // topic count
  enc.writeString('t');
  enc.writeInt32(1); // partition count
  enc.writeInt32(0); // partition index
  enc.writeInt16(errorCode);
  enc.writeInt64(10n); // high watermark
  enc.writeInt64(10n); // last stable
  enc.writeInt64(0n); // log start
  enc.writeInt32(0); // aborted txns
  enc.writeInt32(-1); // preferred replica
  enc.writeBytes(recordsBytes);
  return enc.toBuffer();
}

function coordinatorPayload(errorCode = 0, nodeId = 1, host = '127.0.0.1', port = 9092) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0);
  enc.writeInt16(errorCode);
  enc.writeString(errorCode === 0 ? '' : 'no coordinator');
  enc.writeInt32(nodeId);
  enc.writeString(host);
  enc.writeInt32(port);
  return enc.toBuffer();
}

function joinPayload(leader = 'm1', memberId = 'm1', errorCode = 0) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0);
  enc.writeInt16(errorCode);
  enc.writeInt32(5); // generation
  enc.writeString('range');
  enc.writeString(leader);
  enc.writeString(memberId);
  enc.writeInt32(1);
  enc.writeString('m1');
  enc.writeString(null as any);
  const metadata = new KafkaEncoder();
  metadata.writeInt16(0);
  metadata.writeArray(['t'], (topic: string) => metadata.writeString(topic));
  metadata.writeBytes(null);
  enc.writeBytes(metadata.toBuffer());
  return enc.toBuffer();
}

function syncPayload(assignment: Buffer, errorCode = 0) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0);
  enc.writeInt16(errorCode);
  enc.writeBytes(assignment);
  return enc.toBuffer();
}

function heartbeatPayload(errorCode = 0) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0);
  enc.writeInt16(errorCode);
  return enc.toBuffer();
}

function offsetFetchPayload(topic: string, partition: number, offset: bigint, errorCode = 0) {
  const enc = new KafkaEncoder();
  enc.writeInt32(0);
  enc.writeInt32(1);
  enc.writeString(topic);
  enc.writeInt32(1);
  enc.writeInt32(partition);
  enc.writeInt64(offset);
  enc.writeInt32(0); // leader epoch
  enc.writeString('');
  enc.writeInt16(errorCode);
  return enc.toBuffer();
}

function assignmentBuffer(topic: string, partitions: number[]): Buffer {
  const enc = new KafkaEncoder();
  enc.writeInt16(0);
  enc.writeInt32(1);
  enc.writeString(topic);
  enc.writeInt32(partitions.length);
  for (const p of partitions) enc.writeInt32(p);
  enc.writeBytes(null);
  return enc.toBuffer();
}

function attachFakeSocket(conn: KafkaConnection, address: string, responder: Parameters<typeof makeSocket>[0]): FakeSocket {
  const sock = makeSocket(responder);
  (conn as any).sockets.set(address, sock);
  (sock as any).onData = (frame: Buffer) => (conn as any).handleData(address, frame);
  return sock;
}

describe('KafkaConnection — wire protocol integration with fake sockets', () => {
  test('refreshMetadata, produce, fetch, and getTopicPartitions round-trip', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'], clientId: 'test' });
    const address = '127.0.0.1:9092';
    let produceSeen: Buffer | null = null;
    attachFakeSocket(conn, address, (apiKey, _corr, request) => {
      if (apiKey === API_METADATA) {
        return metadataPayload([{ nodeId: 1, host: '127.0.0.1', port: 9092 }], [{ name: 't', partitions: [0, 1] }]);
      }
      if (apiKey === API_PRODUCE) { produceSeen = request; return producePayload(0, 7n); }
      if (apiKey === API_FETCH) {
        const batch = KafkaEncoder.encodeRecordBatch([
          { key: null, value: Buffer.from('hello'), headers: [{ key: 'h', value: Buffer.from('v') }] },
        ]);
        return fetchPayload(batch);
      }
      return null;
    });

    await conn.refreshMetadata(['t']);
    expect(conn.getTopicPartitions('t')).toEqual([0, 1]);
    expect(conn.getTopicPartitions('missing')).toEqual([]);

    const prod = await conn.produce('t', 0, [{ key: null, value: Buffer.from('payload') }]);
    expect(prod.topics[0].partitions[0].baseOffset).toBe(7n);
    expect(produceSeen).not.toBeNull();

    const records = await conn.fetch('t', 0, 0n);
    expect(records).toHaveLength(1);
    expect(records[0].value.toString()).toBe('hello');
    expect(records[0].headers).toEqual([{ key: 'h', value: Buffer.from('v') }]);
  });

  test('metadata skips error topics and reconnects unknown brokers lazily', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    const address = '127.0.0.1:9092';
    attachFakeSocket(conn, address, (apiKey) => {
      if (apiKey === API_METADATA) {
        return metadataPayload(
          [{ nodeId: 1, host: '127.0.0.1', port: 9092 }, { nodeId: 2, host: '127.0.0.1', port: 2 }],
          [{ name: 'good', partitions: [0] }, { name: 'bad', errorCode: 3, partitions: [0] }],
        );
      }
      return null;
    });
    await conn.refreshMetadata(null);
    expect(conn.getTopicPartitions('good')).toEqual([0]);
    expect(conn.getTopicPartitions('bad')).toEqual([]);
    // Second broker was unreachable (port 2) but connect failures are swallowed
    expect((conn as any).sockets.has('127.0.0.1:2')).toBe(false);
  });

  test('produce errors for unknown topic, unknown partition, and missing leader', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    const address = '127.0.0.1:9092';
    attachFakeSocket(conn, address, (apiKey) => {
      if (apiKey === API_METADATA) {
        return metadataPayload([{ nodeId: 1, host: '127.0.0.1', port: 9092 }], [{ name: 't', partitions: [0] }]);
      }
      if (apiKey === API_METADATA) return metadataPayload([], []);
      return null;
    });
    await expect(conn.produce('missing', 0, [{ key: null, value: Buffer.from('x') }])).rejects.toThrow('Unknown topic: missing');
    await expect(conn.produce('t', 9, [{ key: null, value: Buffer.from('x') }])).rejects.toThrow('Unknown partition: t:9');

    // Leader points to a broker without metadata entry
    (conn as any).topicMetadata.set('lonely', {
      errorCode: 0, name: 'lonely',
      partitions: [{ errorCode: 0, partitionId: 0, leader: 99, replicas: [], isr: [] }],
    });
    await expect(conn.produce('lonely', 0, [{ key: null, value: Buffer.from('x') }])).rejects.toThrow('No leader for lonely:0');
  });

  test('fetch errors mirror produce validation', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    attachFakeSocket(conn, '127.0.0.1:9092', (apiKey) => {
      if (apiKey === API_METADATA) return metadataPayload([{ nodeId: 1, host: '127.0.0.1', port: 9092 }], [{ name: 't', partitions: [0] }]);
      return null;
    });
    await expect(conn.fetch('nope', 0, 0n)).rejects.toThrow('Unknown topic: nope');
    await expect(conn.fetch('t', 5, 0n)).rejects.toThrow('Unknown partition: t:5');
    (conn as any).topicMetadata.set('lonely', {
      errorCode: 0, name: 'lonely',
      partitions: [{ errorCode: 0, partitionId: 0, leader: 88, replicas: [], isr: [] }],
    });
    await expect(conn.fetch('lonely', 0, 0n)).rejects.toThrow('No leader for lonely:0');
  });

  test('group coordination APIs exchange well-formed frames', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    const address = '127.0.0.1:9092';
    const seen: number[] = [];
    const assignment = assignmentBuffer('t', [0]);
    attachFakeSocket(conn, address, (apiKey) => {
      seen.push(apiKey);
      switch (apiKey) {
        case API_FIND_COORDINATOR: return coordinatorPayload(0, 1, '127.0.0.1', 9092);
        case API_JOIN_GROUP: return joinPayload('m1', 'm1', 0);
        case API_SYNC_GROUP: return syncPayload(assignment, 0);
        case API_HEARTBEAT: return heartbeatPayload(0);
        case API_LEAVE_GROUP: return heartbeatPayload(0);
        case API_OFFSET_FETCH: return offsetFetchPayload('t', 0, 42n);
        case API_OFFSET_COMMIT: return heartbeatPayload(0);
        default: return null;
      }
    });

    expect(await conn.findCoordinator('group-1')).toEqual({ nodeId: 1, host: '127.0.0.1', port: 9092 });
    const joined = await conn.joinGroup('group-1', '', 1000, 2000, 'consumer', [{ name: 'range', metadata: Buffer.alloc(0) }]);
    expect(joined.memberId).toBe('m1');
    expect(joined.generationId).toBe(5);
    const synced = await conn.syncGroup('group-1', 5, 'm1', []);
    expect(synced.errorCode).toBe(0);
    expect(synced.assignment.equals(assignment)).toBe(true);
    expect(await conn.heartbeat('group-1', 5, 'm1')).toBe(0);
    await conn.leaveGroup('group-1', 'm1');
    const offsets = await conn.fetchOffsets('group-1', [{ name: 't', partitions: [0] }]);
    expect(offsets.get('t')?.get(0)).toBe(42n);
    await conn.commitOffsets('group-1', 5, 'm1', [{ name: 't', partitions: [{ index: 0, offset: 43n }] }]);
    expect(seen).toContain(API_OFFSET_COMMIT);
  });

  test('coordinator errors and join/sync error payloads surface as errors', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    attachFakeSocket(conn, '127.0.0.1:9092', (apiKey) => {
      if (apiKey === API_FIND_COORDINATOR) return coordinatorPayload(15, 0, '', 0);
      if (apiKey === API_JOIN_GROUP) return joinPayload('m1', 'm1', 27);
      if (apiKey === API_SYNC_GROUP) return syncPayload(assignmentBuffer('t', []), 27);
      return null;
    });
    await expect(conn.findCoordinator('g')).rejects.toThrow('FindCoordinator error: 15');
    await expect(conn.joinGroup('g', '', 1, 1, 'consumer', [])).rejects.toThrow('FindCoordinator error: 15');
  });

  test('sendRequest rejects without a socket, times out, and close rejects pending', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'], requestTimeout: 1000 });
    await expect((conn as any).sendRequest('127.0.0.1:1', API_METADATA, 9, Buffer.alloc(0))).rejects.toThrow('Not connected to 127.0.0.1:1');

    let ended = false;
    const silent = { write() {}, end() { ended = true; } };
    (conn as any).sockets.set('127.0.0.1:9092', silent);
    (conn as any).options.requestTimeout = 30;
    await expect((conn as any).sendRequest('127.0.0.1:9092', API_METADATA, 9, Buffer.alloc(0))).rejects.toThrow('Request timeout');

    (conn as any).options.requestTimeout = 5000;
    const pending = (conn as any).sendRequest('127.0.0.1:9092', API_METADATA, 9, Buffer.alloc(0)).catch((e: Error) => e.message);
    const pendingId = (conn as any).correlationId;
    expect((conn as any).pendingRequests.has(pendingId)).toBe(true);
    await conn.close();
    expect(await pending).toBe('Connection closed');
    expect(ended).toBe(true);
    expect(conn.connected).toBe(false);
  });

  test('handleData waits for complete frames and ignores unknown correlation ids', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:9092'] });
    const address = '127.0.0.1:9092';
    const payload = heartbeatPayload(0);
    const message = Buffer.concat([Buffer.alloc(4), payload]);
    message.writeInt32BE(99, 0);
    const frame = Buffer.concat([Buffer.alloc(4), message]);
    frame.writeInt32BE(message.length, 0);
    // Partial frame first
    (conn as any).handleData(address, frame.subarray(0, 5));
    expect((conn as any).buffers.get(address).length).toBe(5);
    (conn as any).handleData(address, frame.subarray(5));
    expect((conn as any).buffers.get(address).length).toBe(0);
  });

  test('connect fails cleanly when no broker is reachable', async () => {
    const conn = new KafkaConnection({ brokers: ['127.0.0.1:1'], connectionTimeout: 250 });
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await expect(conn.connect()).rejects.toThrow('Failed to connect to any Kafka broker');
    } finally {
      errorSpy.mockRestore();
    }
  }, 10000);
});

// ---------------------------------------------------------------------------
// KafkaClient / KafkaServer with KafkaConnection prototype stubs.
// ---------------------------------------------------------------------------

type Handler = (...args: any[]) => any;
const proto = KafkaConnection.prototype as any;
const originals = new Map<string, Handler>();

function stubProto(name: string, fn: Handler): void {
  if (!originals.has(name)) originals.set(name, proto[name]);
  proto[name] = fn;
}

function restoreProto(): void {
  for (const [name, original] of originals) proto[name] = original;
  originals.clear();
}

const originalSetInterval = globalThis.setInterval;
function fastIntervals(): void {
  const orig = globalThis.setInterval;
  (globalThis as any).setInterval = ((fn: any, ms: number) => orig(fn, Math.min(ms, 10))) as any;
}
function restoreIntervals(): void {
  globalThis.setInterval = originalSetInterval;
}

describe('KafkaClient (KafkaConnection stubbed)', () => {
  afterEach(() => { restoreProto(); restoreIntervals(); });

  test('send produces a correlation-tagged request and resolves from fetched replies', async () => {
    fastIntervals();
    const produced: any[] = [];
    let pendingReply: any = null;
    stubProto('connect', async function (this: any) { this.isConnected = true; });
    stubProto('refreshMetadata', async function (this: any) {});
    stubProto('getTopicPartitions', function (this: any) { return [0]; });
    stubProto('produce', async function (topic: string, partition: number, records: any[]) {
      produced.push({ topic, partition, records });
      return { topics: [{ name: topic, partitions: [{ partitionIndex: partition, errorCode: 0, baseOffset: 1n }] }] };
    });
    stubProto('fetch', async function () {
      if (!pendingReply) return [];
      const reply = pendingReply;
      pendingReply = null;
      return [{ offset: 1n, key: null, value: Buffer.from(JSON.stringify(reply)), headers: [], timestamp: 0n }];
    });
    stubProto('close', async function (this: any) {});

    const client = new KafkaClient({ brokers: ['broker:9092'], clientId: 'c1', timeout: 2000 });
    const pending = client.send('math/Sum', { a: 1, b: 2 });
    // Wait until the request is produced
    for (let i = 0; i < 50 && produced.length === 0; i++) await new Promise((r) => setTimeout(r, 5));
    expect(produced).toHaveLength(1);
    expect(produced[0].topic).toBe('orbit-rpc-math-Sum');
    const requestPayload = JSON.parse(produced[0].records[0].value.toString());
    expect(requestPayload.data).toEqual({ a: 1, b: 2 });
    expect(requestPayload.replyTopic).toContain('orbit-reply-c1-');
    // Deliver the reply on the next fetch poll
    pendingReply = { correlationId: requestPayload.correlationId, response: { sum: 3 } };
    expect(await pending).toEqual({ sum: 3 });
    await client.close();
    expect(client.connected).toBe(false);
  }, 10000);

  test('send rejects on error reply, on request timeout, and on produce failure', async () => {
    fastIntervals();
    let producedPayloads: any[] = [];
    let pendingReply: any = null;
    let failProduce = false;
    stubProto('connect', async function (this: any) { this.isConnected = true; });
    stubProto('refreshMetadata', async function (this: any) {});
    stubProto('getTopicPartitions', function (this: any) { return [0]; });
    stubProto('produce', async function (topic: string, partition: number, records: any[]) {
      if (failProduce) throw new Error('produce failed');
      producedPayloads.push(JSON.parse(records[0].value.toString()));
      return { topics: [] };
    });
    stubProto('fetch', async function () {
      if (!pendingReply) return [];
      const reply = pendingReply;
      pendingReply = null;
      return [{ offset: 1n, key: null, value: Buffer.from(JSON.stringify(reply)), headers: [], timestamp: 0n }];
    });
    stubProto('close', async function (this: any) {});

    const client = new KafkaClient({ brokers: ['broker:9092'], clientId: 'c2', timeout: 3000 });
    const errPromise = client.send('err/Op', {});
    for (let i = 0; i < 50 && producedPayloads.length === 0; i++) await new Promise((r) => setTimeout(r, 5));
    pendingReply = { correlationId: producedPayloads[0].correlationId, error: { message: 'handler failed' } };
    await expect(errPromise).rejects.toThrow('handler failed');

    failProduce = true;
    await expect(client.send('err/Produce', {})).rejects.toThrow('produce failed');
    failProduce = false;

    // Request times out when no reply arrives
    const shortClient = new KafkaClient({ brokers: ['broker:9092'], clientId: 'c3', timeout: 60 });
    await expect(shortClient.send('slow/Op', {})).rejects.toThrow('Request timeout');
    await client.close();
    await shortClient.close();
  }, 10000);

  test('emit dispatches events to the event topic and close rejects pending requests', async () => {
    fastIntervals();
    const produced: any[] = [];
    stubProto('connect', async function (this: any) { this.isConnected = true; });
    stubProto('refreshMetadata', async function (this: any) {});
    stubProto('getTopicPartitions', function (this: any) { return [2]; });
    stubProto('produce', async function (topic: string, partition: number, records: any[]) {
      produced.push({ topic, partition, data: JSON.parse(records[0].value.toString()) });
      return { topics: [] };
    });
    stubProto('fetch', async function (this: any) { return []; });
    stubProto('close', async function (this: any) {});

    const client = new KafkaClient({ brokers: ['broker:9092'], clientId: 'c4', timeout: 5000 });
    await (client as any).dispatchEvent({ pattern: 'orders/created', data: { id: 9 } });
    expect(produced[0].topic).toBe('orbit-event-orders-created');
    expect(produced[0].partition).toBe(2);
    expect(produced[0].data).toEqual({ pattern: 'orders/created', data: { id: 9 } });

    await client.connect();
    const pending = client.send('never/Replies', {}).catch((e: Error) => e.message);
    await new Promise((r) => setTimeout(r, 20));
    await client.close();
    expect(await pending).toBe('Client closed');
  }, 10000);
});

describe('KafkaServer (KafkaConnection stubbed)', () => {
  afterEach(() => { restoreProto(); restoreIntervals(); });

  test('listen joins the group, fetches RPC records, replies, and commits on close', async () => {
    fastIntervals();
    const produced: any[] = [];
    const committed: any[] = [];
    const fetchedTopics: string[] = [];
    let fetchCalls = 0;
    stubProto('connect', async function (this: any) { this.isConnected = true; });
    stubProto('refreshMetadata', async function (this: any) {});
    stubProto('getTopicPartitions', function (this: any) { return [0]; });
    stubProto('findCoordinator', async function () { return { nodeId: 1, host: '127.0.0.1', port: 9092 }; });
    stubProto('joinGroup', async function () {
      return {
        errorCode: 0, generationId: 3, protocolName: 'range', leader: 'm1', memberId: 'm1',
        members: [{ memberId: 'm1', metadata: Buffer.alloc(0) }],
      };
    });
    stubProto('syncGroup', async function () {
      return { errorCode: 0, assignment: assignmentBuffer('orbit-rpc-math-Sum', [0]) };
    });
    stubProto('fetchOffsets', async function (this: any) { return new Map(); });
    stubProto('fetch', async function (topic: string) {
      fetchedTopics.push(topic);
      fetchCalls++;
      if (fetchCalls === 1) {
        return [{
          offset: 0n, key: null, headers: [], timestamp: 0n,
          value: Buffer.from(JSON.stringify({
            data: { a: 2, b: 3 },
            replyTopic: 'orbit-reply-server', replyPartition: 0, correlationId: 'corr-1',
          })),
        }];
      }
      return [];
    });
    stubProto('produce', async function (topic: string, partition: number, records: any[]) {
      produced.push({ topic, partition, value: JSON.parse(records[0].value.toString()) });
      return { topics: [{ name: topic, partitions: [{ partitionIndex: partition, errorCode: 0, baseOffset: 1n }] }] };
    });
    stubProto('heartbeat', async function (this: any) { return 0; });
    stubProto('commitOffsets', async function (_groupId: string, _gen: number, _member: string, topics: any[]) { committed.push(topics); });
    stubProto('leaveGroup', async function (this: any) {});
    stubProto('close', async function (this: any) {});

    const server = new KafkaServer({ brokers: ['broker:9092'], groupId: 'g1', heartbeatInterval: 20, autoCommitInterval: 20 });
    server.addHandler('math/Sum', async (data: any) => ({ sum: data.a + data.b }));
    await server.listen();
    expect(server.listening).toBe(true);

    for (let i = 0; i < 60 && produced.length === 0; i++) await new Promise((r) => setTimeout(r, 5));
    expect(fetchedTopics).toContain('orbit-rpc-math-Sum');
    expect(produced).toHaveLength(1);
    expect(produced[0].topic).toBe('orbit-reply-server');
    expect(produced[0].value.response).toEqual({ sum: 5 });
    expect(produced[0].value.correlationId).toBe('corr-1');
    expect(typeof produced[0].value.duration).toBe('number');

    await server.close();
    expect(server.listening).toBe(false);
    expect(committed.length).toBeGreaterThan(0);
  }, 10000);

  test('event records invoke handlers, errors are logged, heartbeat rebalance rejoins', async () => {
    fastIntervals();
    const events: any[] = [];
    let joins = 0;
    let heartbeats = 0;
    let fetchCalls = 0;
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      stubProto('connect', async function (this: any) { this.isConnected = true; });
      stubProto('refreshMetadata', async function (this: any) {});
      stubProto('getTopicPartitions', function (this: any) { return [0]; });
      stubProto('findCoordinator', async function () { return { nodeId: 1, host: '127.0.0.1', port: 9092 }; });
      stubProto('joinGroup', async function () {
        joins++;
        return { errorCode: 0, generationId: joins, protocolName: 'range', leader: 'm1', memberId: 'm1', members: [{ memberId: 'm1', metadata: Buffer.alloc(0) }] };
      });
      stubProto('syncGroup', async function () {
        return { errorCode: 0, assignment: assignmentBuffer('orbit-rpc-events-User', [0]) };
      });
      stubProto('fetchOffsets', async function (this: any) { return new Map(); });
      stubProto('fetch', async function () {
        fetchCalls++;
        if (fetchCalls === 1) {
          return [{ offset: 0n, key: null, headers: [], timestamp: 0n, value: Buffer.from(JSON.stringify({ data: { id: 1 } })) }];
        }
        return [];
      });
      stubProto('produce', async function () { return { topics: [] }; });
      stubProto('heartbeat', async function () { heartbeats++; return ERROR_REBALANCE_IN_PROGRESS; });
      stubProto('commitOffsets', async function (this: any) {});
      stubProto('leaveGroup', async function (this: any) {});
      stubProto('close', async function (this: any) {});

      const server = new KafkaServer({ brokers: ['broker:9092'], groupId: 'g2', heartbeatInterval: 20, autoCommit: false });
      server.addHandler('events/User', async (data: any) => { events.push(data); }, true);
      await server.listen();
      for (let i = 0; i < 80 && joins < 2; i++) await new Promise((r) => setTimeout(r, 5));
      expect(events).toEqual([{ id: 1 }]);
      expect(heartbeats).toBeGreaterThan(0);
      expect(joins).toBeGreaterThanOrEqual(2);
      await server.close();
    } finally {
      errorSpy.mockRestore();
    }
  }, 10000);

  test('join/sync failures bubble up from listen and close without a consumer state is safe', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      stubProto('connect', async function (this: any) { this.isConnected = true; });
      stubProto('refreshMetadata', async function (this: any) {});
      stubProto('getTopicPartitions', function (this: any) { return []; });
      stubProto('findCoordinator', async function () { return { nodeId: 1, host: '127.0.0.1', port: 9092 }; });
      stubProto('joinGroup', async function () {
        return { errorCode: 27, generationId: 1, protocolName: '', leader: '', memberId: '', members: [] };
      });
      stubProto('leaveGroup', async function (this: any) {});
      stubProto('close', async function (this: any) {});

      const server = new KafkaServer({ brokers: ['broker:9092'], groupId: 'g3' });
      server.addHandler('math/Sum', async () => 1);
      await expect(server.listen()).rejects.toThrow('JoinGroup error: 27');
      await server.close();

      stubProto('joinGroup', async function () {
        return { errorCode: 0, generationId: 1, protocolName: 'range', leader: 'm1', memberId: 'm1', members: [{ memberId: 'm1', metadata: Buffer.alloc(0) }] };
      });
      stubProto('syncGroup', async function () { return { errorCode: 27, assignment: Buffer.alloc(0) }; });
      stubProto('fetchOffsets', async function (this: any) { return new Map(); });
      const server2 = new KafkaServer({ brokers: ['broker:9092'], groupId: 'g4' });
      server2.addHandler('math/Sum', async () => 1);
      await expect(server2.listen()).rejects.toThrow('SyncGroup error: 27');
      await server2.close();
    } finally {
      errorSpy.mockRestore();
    }
  });
});
