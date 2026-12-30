import assert from 'node:assert/strict';
import test from 'node:test';
import { CamelContext, CamelError, Exchange, messageFormat } from 'camel-typescript';

test('payload processors preserve routing metadata and case-sensitive broker headers across retries', async (t) => {
  const camel = new CamelContext();
  t.after(() => camel.stop());
  const packet = { subject: 'orders.eu.created', data: { total: 12 } };
  const headers = { Trace: 'upper', trace: 'lower', via: ['one', 'two'], CamelHttpUri: 'user-value' };
  const metadata = {
    address: packet.subject,
    parameters: { region: 'eu' },
    correlationId: '9007199254740993',
    messageId: 'created',
    headers,
  };
  let reads = 0;
  let writes = 0;
  const format = messageFormat({
    async receive(input) {
      reads++;
      assert.equal(input, packet);
      return { ...metadata, payload: input.data };
    },
    async send(message) {
      assert.deepEqual(message, { ...metadata, payload: { total: 13 } });
      if (++writes === 1) {
        throw new Error('retry serialization');
      }
      return { topic: message.address, value: message.payload, headers: message.headers };
    },
  });
  camel
    .from('direct:forward')
    .errorHandler({
      maximumRedeliveries: 1,
      onRedelivery(ex) {
        assert.deepEqual(ex.body, { total: 13 });
        assert.deepEqual(ex.properties.CamelMessage, metadata);
      },
    })
    .unmarshal(format)
    .transform((payload, ex) => {
      assert.deepEqual(ex.properties.CamelMessage, metadata);
      assert.equal(ex.headers.CamelHttpUri, undefined);
      assert.equal(ex.headers.trace, 'camel');
      return { total: payload.total + 1 };
    })
    .marshal(format);
  await camel.start();
  const ex = await camel.request('direct:forward', packet, { Trace: 'camel' });
  assert.deepEqual(ex.body, { topic: packet.subject, value: { total: 13 }, headers });
  assert.deepEqual([reads, writes], [1, 2]);
  assert.equal(packet.data.total, 12);
});

test('metadata travels with copied exchanges, null payloads and overlapping deliveries', async () => {
  const format = messageFormat({
    receive: ({ id, data }) => ({ correlationId: id, payload: data }),
    send: ({ correlationId, payload }) => ({ key: correlationId, value: payload }),
  });
  const inputs = [new Exchange({ id: 'a', data: null }), new Exchange({ id: 'b', data: false })];
  const copies = await Promise.all(inputs.map(async (ex) => ex.copy(await format.unmarshalExchange(ex))));
  assert.deepEqual(await format.marshalExchange(copies[1]), { key: 'b', value: false });
  assert.deepEqual(await format.marshalExchange(copies[0]), { key: 'a', value: null });
  assert.equal(await format.unmarshal(inputs[0].body), null);
  assert.throws(() => format.marshalExchange(new Exchange(1)), CamelError);
});

test('failed decoding leaves the wire record and Camel properties available for redelivery', async () => {
  const format = messageFormat({ receive: () => ({ address: 'missing' }), send: () => assert.fail() });
  const body = Buffer.from('invalid');
  const ex = new Exchange(body);
  await assert.rejects(format.unmarshalExchange(ex), /payload/);
  assert.equal(ex.body, body);
  assert.equal(ex.getProperty('CamelMessage'), undefined);
});

test('exchange encoders can use headers and publish the selected content type on success', async (t) => {
  const camel = new CamelContext();
  t.after(() => camel.stop());
  camel.from('direct:encode').marshal({
    marshal: () => assert.fail('the exchange hook takes precedence'),
    marshalExchange: (ex) => ex.getHeader('prefix') + ex.body,
    contentType: 'text/plain',
  });
  await camel.start();
  const ex = await camel.request('direct:encode', 'sent', { prefix: 'message:' });
  assert.equal(ex.body, 'message:sent');
  assert.equal(ex.headers['Content-Type'], 'text/plain');
});
