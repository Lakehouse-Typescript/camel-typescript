import assert from 'node:assert/strict';
import test from 'node:test';
import { CamelContext, CamelError, jsonBigInt } from 'camel-typescript';

test('JSON routes carry signed integer extremes, exact neighboring IDs and declared CSV fields', async () => {
  const camel = new CamelContext();
  const options = { fields: ['id'] };
  const json = jsonBigInt(options);
  options.fields.length = 0;
  const input =
    '[{"id":"-9223372036854775808","other":9223372036854775807,"station":"東京"},' +
    '{"id":9007199254740993,"count":17},{"id":9007199254740992,"child":{"id":1}},{"id":null}]';
  const expected = [
    { id: -(1n << 63n), other: (1n << 63n) - 1n, station: '東京' },
    { id: 9007199254740993n, count: 17 },
    { id: 9007199254740992n, child: { id: 1n } },
    { id: null },
  ];
  camel
    .from('direct:ingest')
    .unmarshal(json)
    .process((ex) => assert.deepEqual(ex.body, expected))
    .marshal(json);
  camel.from('direct:plain').unmarshal('json');
  await camel.start();
  try {
    for (const payload of [input, Buffer.from(input)]) {
      const reply = await camel.request('direct:ingest', payload);
      assert.equal(reply.body, input.replace('"-9223372036854775808"', '-9223372036854775808'));
      assert.equal(reply.headers['Content-Type'], 'application/json');
      assert.deepEqual(json.unmarshal(reply.body), expected);
    }
    assert.deepEqual(await camel.requestBody('direct:plain', '{"id":"5"}'), { id: '5' });
  } finally {
    await camel.stop();
  }
});

test('integer decoding distinguishes object fields from array positions and decimal tokens', () => {
  const codec = jsonBigInt({ fields: ['0', 'id', '__proto__'] });
  const parsed = codec.unmarshal('[3,{"0":5,"__proto__":"42","id":"007","amount":1.25,"rate":2e3}]');
  assert.deepEqual(parsed, [3, { 0: 5n, ['__proto__']: 42n, id: 7n, amount: 1.25, rate: 2000 }]);
  assert.equal(codec.marshal([{ id: '-007' }, { id: 3 }]), '[{"id":-7},{"id":3}]');
  assert.equal(codec.unmarshal('9007199254740993'), 9007199254740993n);
  assert.equal(codec.unmarshal('9007199254740991'), 9007199254740991);
  assert.equal(codec.unmarshal('1.0'), 1);
  assert.equal(codec.unmarshal('1.8e9'), 1.8e9);
  assert.equal(codec.unmarshal('"-9007199254740993"'), '-9007199254740993');
  assert.equal(codec.marshal(1n << 255n), String(1n << 255n));
  const large = '8'.repeat(450);
  assert.equal(codec.unmarshal(large), BigInt(large));
});

test('integer fields reject ambiguous or rounded inputs and invalid byte streams', () => {
  const codec = jsonBigInt({ fields: ['id'] });
  for (const token of ['1e8', '0.5', '""', '"1.0"', '"x"', '" 3"', 'false', '[]', '{}']) {
    assert.throws(() => codec.unmarshal('{"id":' + token + '}'), CamelError);
  }
  for (const id of [9007199254740992, 0.5, NaN, Infinity, '1e8']) {
    assert.throws(() => codec.marshal({ id }), CamelError);
  }
  assert.throws(() => codec.unmarshal('1e999'), /Non-finite/);
  assert.throws(() => codec.marshal(NaN), /Non-finite/);
  assert.throws(() => codec.marshal(undefined), /cannot be serialized/);
  assert.throws(() => codec.unmarshal(Uint8Array.of(34, 0xff, 34)), TypeError);
  assert.throws(() => codec.unmarshal('['), SyntaxError);
  for (const fields of [null, 'trip_id', [5], ['']]) assert.throws(() => jsonBigInt({ fields }), CamelError);
});
