import {
  CamelContext,
  Exchange,
  body,
  jsonBigInt,
  messageFormat,
  endpoint,
  header,
  simple,
  simplePredicate,
  type Processor,
  type DataFormat,
  type Predicate,
  type Steps,
} from 'camel-typescript';
import { schemaRegistry, type RegistrySerde } from 'camel-typescript/schema-registry';
import { loadYaml } from 'camel-typescript/yaml';

const ctx: CamelContext = loadYaml('- from: { uri: "direct:in" }');
const uppercase = endpoint<string, string>('direct:upper');
const price = endpoint<{ amount: number }, string>('direct:price');
ctx.from(uppercase).transform((value) => value.toUpperCase());
const render: Steps<string> = ctx
  .from(price)
  .setHeader('amount', (ex) => ex.body.amount)
  .transform((order) => order.amount)
  .transform(async (amount) => amount.toFixed(2))
  .to(uppercase);
render.process((ex) => {
  ex.body = ex.body.trim();
});
const messages = endpoint<string[], number>('direct:count');
ctx
  .from(messages)
  .split(body<string[]>(), (s) => s.to(uppercase))
  .transform((items) => items.length);
const check: Predicate<number> = simplePredicate('${body} >= 10');
const write: Processor<string> = (ex) => {
  ex.headers.id = ex.body.length;
};
const codec: DataFormat<number, string> = { marshal: (n) => n.toString(), unmarshal: (data) => Number(data) };
ctx
  .from<number>('direct:formats')
  .validate(check)
  .marshal(codec)
  .process(write)
  .unmarshal(codec)
  .convertBodyTo('string')
  .process(write)
  .setBody(simple<string>('${body}'))
  .process(write);
ctx.from<string>('direct:header').setHeader('id', header<string>('request-id'));
ctx
  .from<string>('direct:append')
  .transform((x) => x + '!')
  .to(uppercase);
const template = ctx.createProducerTemplate();
const response: Promise<Exchange<string>> = template.request(price, { amount: 5 });
const count: Promise<number> = template.requestBody(messages, ['a', 'b']);
const ok: Promise<void> = template.sendBody(price, { amount: 52 });
void [response, count, ok];
// @ts-expect-error The order amount must be numeric.
void ctx.requestBody(price, { amount: '5' });
// @ts-expect-error A one-way send still checks the endpoint input.
void template.sendBody(uppercase, 1);
// @ts-expect-error A numeric body cannot enter a string endpoint.
ctx.from<number>('direct:wrong').to(uppercase);
// @ts-expect-error The reply type is a string.
const invalid: Promise<number> = template.requestBody(price, { amount: 5 });
void invalid;
ctx
  .from<number>('direct:next')
  .transform(String)
  .process((ex) => {
    // @ts-expect-error A transformation changes the input type of the next processor.
    ex.body.toFixed();
  });

declare const serde: RegistrySerde;
type Order = { id: string };
const orders = schemaRegistry<Order>(serde, {
  subject: 'orders-value',
  reader: { subject: 'orders-value', version: 2 },
  version: 2,
});
const orderBytes: Steps<Uint8Array | null> = ctx.from<Order>('direct:write').marshal(orders);
orderBytes
  .unmarshal(orders)
  .transform((order) => order?.id)
  .process((ex) => {
    ex.body?.toUpperCase();
  });
const decoded: Steps<Order | null> = ctx.from<Buffer>('direct:buffer').unmarshal(orders);
decoded.transform((order) => {
  // @ts-expect-error A record may be a Kafka tombstone.
  return order.id;
});
const inferred = schemaRegistry(serde, { validate: async (value) => ({ id: String(value) }) });
ctx
  .from<Uint8Array | null>('direct:validate')
  .unmarshal(inferred)
  .transform((order) => order?.id);
// @ts-expect-error Marshal uses either an existing version or a registration request.
schemaRegistry(serde, { subject: 'orders', version: 1, schema: { schema: '"string"' } });
// @ts-expect-error A pinned writer requires a subject.
schemaRegistry(serde, { version: 2 });
// @ts-expect-error Decoding a frame requires bytes.
ctx.from<string>('direct:bad-frame').unmarshal(orders);
// @ts-expect-error An order ID must be a string.
ctx.from<{ id: number }>('direct:bad-order').marshal(orders);

const trips = jsonBigInt<{ trip_id: bigint }>({ fields: ['trip_id'] });
const typedTrips: Steps<{ trip_id: bigint }> = ctx.from<Uint8Array>('direct:readTrips').unmarshal(trips);
const outgoing: Steps<string> = typedTrips.marshal(trips);
outgoing.unmarshal(trips).transform((row) => row.trip_id + 1n);
// @ts-expect-error trip IDs must match the declared body type
ctx.from<{ trip_id: number }>('direct:unsafeTrip').marshal(trips);

const delivery = messageFormat({
  receive: (wire: { topic: string; value: bigint }) => ({
    address: wire.topic,
    payload: { id: wire.value },
    correlationId: 'trace',
  }),
  send: ({ address, payload, correlationId }) => ({
    subject: address,
    data: payload.id.toString(),
    correlationId,
  }),
});
const forwarded: Steps<{ subject: string; data: string; correlationId: string }> = ctx
  .from<{ topic: string; value: bigint }>('direct:envelopes')
  .unmarshal(delivery)
  .transform((order) => ({ id: order.id + 1n }))
  .marshal(delivery);
forwarded.process((ex) => {
  ex.body.data.toUpperCase();
});
// @ts-expect-error the wire input requires a topic and value
ctx.from<Uint8Array>('direct:wrong-record').unmarshal(delivery);
// @ts-expect-error the transformed payload must keep the declared shape
ctx.from<{ id: number }>('direct:wrong-payload').marshal(delivery);
