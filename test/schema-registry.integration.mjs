import assert from 'node:assert/strict';
import test from 'node:test';
import { CamelContext, deadLetterChannel } from 'camel-typescript';
import { schemaRegistry } from 'camel-typescript/schema-registry';
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import {
  InMemoryRegistryStore,
  SchemaRegistryHttpServer,
  SchemaRegistryService,
} from 'schema-registry-kafka/server';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

async function registry(t) {
  const store = new InMemoryRegistryStore();
  const server = new SchemaRegistryHttpServer({ service: new SchemaRegistryService({ store }) });
  const camel = new CamelContext();
  t.after(async () => {
    await camel.stop();
    await server.close();
    await store.close();
  });
  await server.listen(0, '127.0.0.1');
  const client = new SchemaRegistryClient({ baseUrl: 'http://127.0.0.1:' + server.server.address().port });
  return { camel, client, serde: new SchemaRegistrySerde(client) };
}

test('upgrade mixed Avro versions, recover a failed lookup, and keep the writer ID on each exchange', async (t) => {
  const { camel, client, serde } = await registry(t);
  const subject = 'orders-value';
  const reader = { subject, version: 2 };
  const id = { name: 'id', type: 'string' };
  const currency = { name: 'currency', type: 'string', default: 'EUR' };
  const avro = (fields) => ({ schema: JSON.stringify({ name: 'Order', type: 'record', fields }) });
  const old = await client.registerSchema(subject, avro([id]));
  const current = await client.registerSchema(subject, avro([id, currency]));
  const producer = new SchemaRegistrySerde(client);
  const v1 = await producer.encodeVersion(subject, 1, { id: 'A' });
  const v2 = await producer.encodeVersion(subject, 2, { id: 'B', currency: 'USD' });
  const register = t.mock.method(client, 'registerSchema');
  const versions = t.mock.method(client, 'getVersion');
  versions.mock.mockImplementationOnce(async () => {
    throw new Error('temporarily unavailable');
  });
  const format = schemaRegistry(serde, { subject, reader, version: 2 });
  camel.from('direct:upgrade').errorHandler({ maximumRedeliveries: 1 }).unmarshal(format).marshal(format);
  await camel.start();
  for (const [bytes, writer, expected] of [
    [v1, old.id, 'EUR'],
    [v2, current.id, 'USD'],
  ]) {
    const ex = await camel.request('direct:upgrade', bytes);
    assert.equal(ex.properties.CamelSchemaRegistryId, writer);
    assert.deepEqual(ex.properties.CamelSchemaRegistryReader, { ...reader, id: current.id });
    const output = await producer.decode(ex.body);
    assert.equal(output.schemaId, current.id);
    assert.equal(output.value.currency, expected);
  }
  const deletion = await camel.request('direct:upgrade', null);
  assert.equal(deletion.body, null);
  assert.equal(deletion.properties.CamelSchemaRegistryTombstone, true);
  assert.equal(versions.mock.callCount(), 2);
  assert.equal(register.mock.callCount(), 0);
  assert.equal(camel.routes[0].stats.redelivered, 1);
});

test('route JSON Schema and nested Protobuf data with registration and malformed-frame recovery', async (t) => {
  const { camel, serde } = await registry(t);
  const json = schemaRegistry(serde, {
    subject: 'counts-value',
    schema: { schemaType: 'JSON', schema: '{"type":"integer"}' },
  });
  const proto = schemaRegistry(serde, {
    subject: 'results-value',
    messageName: 'shop.Order.Result',
    schema: {
      schemaType: 'PROTOBUF',
      schema: 'syntax = "proto3"; package shop; message Order { message Result { int32 count = 1; } }',
    },
  });
  camel.from('direct:json').marshal(json).unmarshal(json);
  camel.from('direct:proto').marshal(proto).unmarshal(proto);
  camel.from('direct:dead').errorHandler(deadLetterChannel('mock:dead')).unmarshal(json);
  await camel.start();
  const integer = await camel.request('direct:json', 0);
  assert.equal(integer.body, 0);
  assert.equal(integer.properties.CamelSchemaRegistryType, 'JSON');
  await assert.rejects(camel.request('direct:json', 'bad'), /JSON Schema validation/);
  const ex = await camel.request('direct:proto', { count: 7 });
  assert.deepEqual(ex.body, { count: 7 });
  assert.equal(ex.properties.CamelSchemaRegistryType, 'PROTOBUF');
  assert.equal(ex.properties.CamelSchemaRegistryMessageName, 'shop.Order.Result');
  const bad = Uint8Array.of(0, 0, 0);
  await camel.request('direct:dead', bad);
  assert.deepEqual(camel.getMockEndpoint('mock:dead').bodies, [bad]);
});
