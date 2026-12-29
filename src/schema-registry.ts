import type { DataFormat } from './builder.js';
import { CamelError, type Awaitable, type Exchange } from './exchange.js';

type SchemaType = 'AVRO' | 'JSON' | 'PROTOBUF';
interface SchemaVersion {
  subject: string;
  version: number;
}
interface SchemaRegistration {
  schema: string;
  schemaType?: SchemaType;
  references?: readonly (SchemaVersion & { name: string })[];
}
interface DecodedMessage {
  schemaId: number;
  schemaType: SchemaType;
  messageName?: string;
  reader?: SchemaVersion & { id: number };
  value: unknown;
}

/** The subset of SchemaRegistrySerde used by the format. The caller owns its client and caches. */
export interface RegistrySerde {
  decode(
    bytes: Uint8Array,
    options: { subject?: string; reader?: SchemaVersion },
  ): Awaitable<DecodedMessage | null>;
  encode(
    subject: string,
    request: SchemaRegistration,
    value: unknown,
    options: { messageName?: string },
  ): Awaitable<Uint8Array | null>;
  encodeVersion?(
    subject: string,
    version: number,
    value: unknown,
    options: { messageName?: string },
  ): Awaitable<Uint8Array | null>;
}

export type SchemaRegistryOptions<T> = {
  /** Resolve incoming frames against this reader. The frame still identifies the writer. */
  reader?: SchemaVersion;
  /** Validate or transform the decoded value before replacing the body. */
  validate?: (value: unknown) => Awaitable<T>;
  /** Fully qualified Protobuf message to write. */
  messageName?: string;
} & (
  | { subject?: string; version?: never; schema?: never }
  | { subject: string; version: number; schema?: never }
  | { subject: string; schema: SchemaRegistration; version?: never }
);

function checkVersion(version: number): void {
  if (!Number.isSafeInteger(version) || version < 1)
    throw new CamelError('Schema Registry version must be a positive integer');
}

/** A Confluent wire format for Avro, JSON Schema and Protobuf. Null represents a Kafka tombstone. */
export function schemaRegistry<T = unknown>(
  serde: RegistrySerde,
  options: SchemaRegistryOptions<T> = {},
): DataFormat<T | null, Uint8Array | null> {
  const { subject, version, schema, messageName, validate } = options;
  const reader = options.reader && { ...options.reader };
  if ((subject !== undefined || version !== undefined || schema !== undefined) && !subject?.trim())
    throw new CamelError('Schema Registry requires a subject');
  if (version !== undefined) {
    checkVersion(version);
    if (schema !== undefined) throw new CamelError('Choose a writer version or a schema to register');
    if (!serde.encodeVersion) throw new CamelError('Pinned writers require a serde with encodeVersion');
  }
  if (reader) {
    checkVersion(reader.version);
    if (!reader.subject?.trim()) throw new CamelError('Schema Registry requires a reader subject');
  }
  const readOptions = {
    ...(subject === undefined ? {} : { subject }),
    ...(reader === undefined ? {} : { reader }),
  };
  const writeOptions = messageName === undefined ? {} : { messageName };

  async function decode(bytes: Uint8Array | null, ex?: Exchange): Promise<T | null> {
    if (bytes !== null && !(bytes instanceof Uint8Array))
      throw new CamelError('Schema Registry expects a Uint8Array or null');
    const message = bytes === null ? null : await serde.decode(bytes, readOptions);
    if (bytes !== null && !message) throw new CamelError('Expected a decoded Schema Registry frame');
    if (
      message &&
      reader &&
      (message.reader?.subject !== reader.subject || message.reader.version !== reader.version)
    )
      throw new CamelError('Serde did not resolve the requested Schema Registry reader');
    let value: T | null = null;
    if (message) {
      ex?.signal.throwIfAborted();
      value = validate ? await validate(message.value) : (message.value as T);
    }
    if (ex) {
      ex.signal.throwIfAborted();
      ex.setProperty('CamelSchemaRegistryId', message?.schemaId)
        .setProperty('CamelSchemaRegistryType', message?.schemaType)
        .setProperty('CamelSchemaRegistryMessageName', message?.messageName)
        .setProperty('CamelSchemaRegistryReader', message?.reader)
        .setProperty('CamelSchemaRegistryTombstone', bytes === null);
    }
    return value;
  }

  return {
    contentType: 'application/octet-stream',
    unmarshal: (bytes) => decode(bytes),
    unmarshalExchange: (ex) => decode(ex.body, ex),
    async marshal(value) {
      if (value === null) return null;
      let bytes: Uint8Array | null;
      if (version !== undefined && serde.encodeVersion) {
        bytes = await serde.encodeVersion(subject, version, value, writeOptions);
      } else if (schema !== undefined) {
        bytes = await serde.encode(subject, schema, value, writeOptions);
      } else {
        throw new CamelError('Marshalling requires a subject and a writer version or schema');
      }
      if (bytes === null) throw new CamelError('Expected a Schema Registry frame for a non-null value');
      return bytes;
    },
  };
}
