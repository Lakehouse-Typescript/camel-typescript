import assert from 'node:assert/strict';
import test from 'node:test';
import { CamelContext, CamelError, deadLetterChannel } from 'camel-typescript';
import { schemaRegistry } from 'camel-typescript/schema-registry';

function context(t) {
  const camel = new CamelContext();
  t.after(() => camel.stop());
  return camel;
}

const subject = 'orders-value';
const reader = { subject, version: 2 };
const resolved = { ...reader, id: 76 };
const frame = Buffer.from([0, 0, 0, 0, 42, 8, 5]);
const message = { schemaId: 42, schemaType: 'PROTOBUF', messageName: 'shop.Order', value: { id: 5 } };

test('decode and pinned encode retry at the failed step, keeping input metadata and bytes', async (t) => {
  const camel = context(t);
  let reads = 0;
  let writes = 0;
  let checks = 0;
  const replacement = Uint8Array.of(0, 0, 0, 0, 76, 8, 6);
  const format = schemaRegistry(
    {
      decode(bytes, options) {
        assert.equal(bytes, frame);
        assert.deepEqual(options, { subject, reader });
        if (++reads === 1) throw new Error('read unavailable');
        return { ...message, reader: resolved };
      },
      encodeVersion(name, version, value, options) {
        assert.equal(name, subject);
        assert.equal(version, 2);
        assert.deepEqual(value, { id: 6 });
        assert.deepEqual(options, { messageName: 'shop.Order' });
        if (++writes === 1) throw new Error('write unavailable');
        return replacement;
      },
    },
    {
      subject,
      reader,
      version: 2,
      messageName: 'shop.Order',
      async validate(value) {
        checks++;
        return { id: value.id + 1 };
      },
    },
  );
  camel
    .from('direct:migrate')
    .errorHandler({
      maximumRedeliveries: 1,
      onRedelivery(ex) {
        if (checks === 0) {
          assert.equal(ex.body, frame);
          assert.equal(ex.properties.CamelSchemaRegistryId, undefined);
        } else {
          assert.deepEqual(ex.body, { id: 6 });
          assert.equal(ex.properties.CamelSchemaRegistryId, 42);
          assert.equal(ex.headers['Content-Type'], undefined);
        }
      },
    })
    .unmarshal(format)
    .marshal(format);
  await camel.start();
  const ex = await camel.request('direct:migrate', frame);
  assert.equal(ex.body, replacement);
  assert.equal(ex.headers['Content-Type'], 'application/octet-stream');
  assert.equal(ex.properties.CamelSchemaRegistryId, 42);
  assert.equal(ex.properties.CamelSchemaRegistryType, 'PROTOBUF');
  assert.equal(ex.properties.CamelSchemaRegistryMessageName, 'shop.Order');
  assert.deepEqual(ex.properties.CamelSchemaRegistryReader, resolved);
  assert.equal(ex.properties.CamelSchemaRegistryTombstone, false);
  assert.deepEqual([reads, checks, writes], [2, 1, 2]);
  assert.equal(camel.routes[0].stats.redelivered, 2);
});

test('a tombstone clears old metadata and skips lookup, validation and registration', async (t) => {
  const camel = context(t);
  const format = schemaRegistry(
    {
      decode(bytes) {
        assert.equal(bytes, frame);
        return { ...message, reader: resolved };
      },
    },
    { subject, schema: { schema: '"string"' }, validate: (row) => row.id },
  );
  camel.from('direct:delete').unmarshal(format).setBody(null).unmarshal(format).marshal(format);
  await camel.start();
  const ex = await camel.request('direct:delete', frame);
  assert.equal(ex.body, null);
  assert.equal(ex.properties.CamelSchemaRegistryTombstone, true);
  for (const key of ['Id', 'Type', 'MessageName', 'Reader']) {
    assert.equal('CamelSchemaRegistry' + key in ex.properties, false);
  }
});

test('schema registration forwards references and an explicit message name', async () => {
  const schema = {
    schemaType: 'PROTOBUF',
    schema: 'import "order.proto";',
    references: [{ name: 'order.proto', subject: 'order', version: 1 }],
  };
  const format = schemaRegistry(
    {
      encode(...args) {
        assert.deepEqual(args, [subject, schema, message.value, { messageName: 'shop.Order' }]);
        return frame;
      },
      decode: () => message,
    },
    { subject, schema, messageName: 'shop.Order' },
  );
  assert.equal(await format.marshal(message.value), frame);
  assert.equal(await format.unmarshal(frame), message.value);
  assert.equal(await format.unmarshal(null), null);
});

test('a framed null is distinct from a Kafka tombstone on read', async (t) => {
  const camel = context(t);
  const format = schemaRegistry({ decode: () => ({ schemaId: 11, schemaType: 'JSON', value: null }) });
  camel.from('direct:read').unmarshal(format);
  await camel.start();
  const ex = await camel.request('direct:read', frame);
  assert.equal(ex.body, null);
  assert.equal(ex.properties.CamelSchemaRegistryTombstone, false);
  assert.equal(ex.properties.CamelSchemaRegistryId, 11);
});

test('validator failures preserve the original frame for dead lettering', async (t) => {
  const camel = context(t);
  const failure = new TypeError('invalid order');
  const format = schemaRegistry(
    { decode: () => message },
    {
      validate: async () => {
        throw failure;
      },
    },
  );
  camel.from('direct:bad').errorHandler(deadLetterChannel('mock:dead')).unmarshal(format).to('mock:ok');
  await camel.start();
  const ex = await camel.request('direct:bad', frame);
  assert.equal(ex.properties.CamelExceptionCaught, failure);
  assert.equal(ex.properties.CamelSchemaRegistryId, undefined);
  assert.deepEqual(camel.getMockEndpoint('mock:dead').bodies, [frame]);
  assert.equal(camel.getMockEndpoint('mock:ok').receivedCounter, 0);
});

test('reader pins fail closed with an older serde or a different version', async () => {
  for (const result of [message, { ...message, reader: { ...resolved, version: 1 } }]) {
    const format = schemaRegistry({ decode: () => result }, { reader });
    await assert.rejects(format.unmarshal(frame), /requested Schema Registry reader/);
  }
  assert.throws(() => schemaRegistry({}, { subject, version: 2 }), /encodeVersion/);
});

test('rejects invalid options, input and ambiguous serde results', async () => {
  for (const options of [
    { version: 1 },
    { subject: '', schema: { schema: '"int"' } },
    { reader: { version: 2 } },
    { subject, version: 1, schema: { schema: '"int"' } },
    { reader: { subject, version: 0.5 } },
    { subject, version: -1 },
  ])
    assert.throws(() => schemaRegistry({}, options), CamelError);
  const format = schemaRegistry(
    { decode: () => null, encode: () => null },
    { subject, schema: { schema: '"string"' } },
  );
  await assert.rejects(format.unmarshal('invalid'), /Uint8Array/);
  await assert.rejects(format.unmarshal(frame), /decoded Schema Registry frame/);
  await assert.rejects(format.marshal('value'), /non-null value/);
  await assert.rejects(schemaRegistry({}).marshal('value'), /Marshalling requires/);
});
