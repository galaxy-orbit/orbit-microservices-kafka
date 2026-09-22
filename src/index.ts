import { registerTransport, Transport } from '@galaxy-stack/orbit-microservices';
import { KafkaServer, type KafkaServerOptions } from './kafka-server';
import { KafkaClient, type KafkaClientOptions } from './kafka-client';

registerTransport(Transport.KAFKA, KafkaServer, KafkaClient);

export { KafkaServer, type KafkaServerOptions } from './kafka-server';
export { KafkaClient, type KafkaClientOptions } from './kafka-client';
export { KafkaConnection, type KafkaConnectionOptions } from './kafka-connection';
export {
  KafkaEncoder,
  KafkaDecoder,
  type KafkaRecord,
  type BrokerMetadata,
  type TopicMetadata,
  type PartitionMetadata,
  type ProduceResponse,
  type FetchResponse,
  type RecordBatch,
} from './kafka-protocol';
