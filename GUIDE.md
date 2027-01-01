# Camel messaging, queue and YAML guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Queues](#bound-a-work-queue) · [Beam windows](#route-event-time-updates-from-beam) · [Schema Registry](#upgrade-schema-registry-messages) · [YAML routes](#run-a-yaml-route) · [Development](#development)

## Send a message

| Call                                             | Result                                                |
| ------------------------------------------------ | ----------------------------------------------------- |
| `await camel.requestBody(target, body, headers)` | Reply body                                            |
| `await camel.request(target, body, headers)`     | Exchange with the reply, headers and route properties |
| `await camel.sendBody(target, body, headers)`    | One-way delivery                                      |
| `await camel.send(target, exchange)`             | Delivery using your exchange and its pattern          |

A `direct:` call waits for the consumer. A `seda:` call puts a message on a bounded in-memory queue. By default, requests wait for the consumer's reply and one-way sends return after admission. `await camel.awaitIdle()` joins current deliveries and their background work. `stop()` closes the sources and drains accepted messages.

### Bound a work queue

Save this as `orders.mjs` and run `node orders.mjs`. The direct route forwards each order to one of two pricing workers and returns the calculated total.

```js
import { CamelContext } from 'camel-typescript';

const camel = new CamelContext();
camel.from('direct:order').to('seda:price?blockWhenFull=true&offerTimeout=1000');
camel
  .from('seda:price?size=32&concurrentConsumers=2')
  .transform(({ units, price }) => units * price)
  .to('mock:totals');

await camel.start();
try {
  const total = await camel.requestBody('direct:order', { units: 4, price: 125 });
  console.log(total); // 500
  await camel.getMockEndpoint('mock:totals').expectedBodiesReceived(500).assertIsSatisfied();
} finally {
  await camel.stop();
}
```

The queue holds up to 32 waiting messages alongside the two active workers. Here `blockWhenFull=true` lets the producer wait up to one second for a slot. Set `offerTimeout` for admission and `timeout` for the reply, both in milliseconds. Pass an `AbortSignal` as the fourth argument to `requestBody` to cancel a waiting request.

### Route event-time updates from Beam

The [windowed orders example](examples/windowed-orders.mjs) delivers each new total as soon as Beam emits it. A late sale updates the same store and window, so the final revenue is 29. In a fresh project with the two local archives, run

```sh
npm install ./beam-typescript-0.1.0.tgz ./camel-typescript-0.1.0.tgz
node node_modules/camel-typescript/examples/windowed-orders.mjs
```

```text
west/0 early 20
west/0 onTime 25
west/0 late 29
```

For a live source, `lookahead: false` lets the first item start work immediately. Use `CamelSplitIndex` to track delivery order. For a finite feed, the default streaming mode reads one item ahead so it can also identify the last item and report the total size.

## Route exact integer IDs

Use `jsonBigInt` on routes that exchange JSON with typed readers. It writes JavaScript `bigint` values as JSON integer literals and reads integer literals outside the safe number range as `bigint`. List object fields that should always use `bigint`, including small IDs and decimal integer strings from CSV.

```ts
import { CamelContext, jsonBigInt } from 'camel-typescript';

const camel = new CamelContext();
const trips = jsonBigInt<{ trip_id: bigint; count: number }>({ fields: ['trip_id'] });
camel.from<string>('direct:trips').unmarshal(trips).marshal(trips);

await camel.start();
try {
  const raw = '{"trip_id":"9007199254740993","count":2}';
  console.log(await camel.requestBody('direct:trips', raw));
  // {"trip_id":9007199254740993,"count":2}
} finally {
  await camel.stop();
}
```

Field names apply to objects at every depth. Null stays null. Supply an integer literal or a signed decimal integer string for each selected ID. Other strings retain their text, and ordinary fractional and exponent tokens use JavaScript numbers. Use `bigint` directly for large IDs created in code.

## Route an AsyncAPI message

Use `messageFormat` to work on a payload and keep its address, application headers, correlation ID and channel parameters on the exchange. The example uses the [generated orders module](https://github.com/Lakehouse-Typescript/asyncapi-typescript/blob/main/GUIDE.md#cloudevents-and-brokers) and [CloudEvents bindings](https://github.com/Lakehouse-Typescript/cloudevents-typescript/blob/main/GUIDE.md#route-a-structured-envelope).

```ts
import { headers } from '@nats-io/transport-node';
import { CamelContext, messageFormat } from 'camel-typescript';
import { kafkaBinding, natsBinding, type NatsDelivery } from 'cloudevents-typescript';
import { bind } from './orders.mjs';

const camel = new CamelContext();
const nats = bind(natsBinding({ headers }));
const kafka = bind(kafkaBinding({ key: (event) => event.id }));
const orders = messageFormat({
  receive: (packet: NatsDelivery) => nats.receive('readOrder', packet),
  send: (message) => kafka.send('publishOrder', message),
});
camel
  .from<NatsDelivery>('direct:orders')
  .unmarshal(orders)
  .transform((event) => ({
    ...event,
    data: { ...event.data, totalCents: event.data.totalCents + 1 },
  }))
  .marshal(orders);
```

Start Camel and pass a NATS delivery to `camel.requestBody('direct:orders', packet)` to get a Kafka producer record. The two operations validate the incoming and outgoing envelopes. `exchange.properties.CamelMessage` holds all decoded fields except `payload`. This preserves case-sensitive application headers independently of Camel's routing headers. A copied exchange carries the same metadata, and each encoding uses its current body.

## Upgrade Schema Registry messages

Use `schemaRegistry` with a shared [`SchemaRegistrySerde`](https://github.com/Lakehouse-Typescript/schema-registry-kafka) to route Confluent-framed Avro, JSON Schema or Protobuf values. Install `schema-registry-kafka` alongside Camel for this route. For pinned versions, choose a build that supports `reader` and `encodeVersion`.

Suppose the Avro subject `orders-value` added a `currency` field in version 2 with a default of `EUR`. This route reads both versions and writes version 2. The registry client uses the URL in `SCHEMA_REGISTRY_URL` or a local registry on port 8081.

```ts
import { CamelContext, endpoint } from 'camel-typescript';
import { schemaRegistry } from 'camel-typescript/schema-registry';
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

type Order = { id: string; currency: string };
type Frame = Uint8Array | null;
const client = new SchemaRegistryClient({
  baseUrl: process.env.SCHEMA_REGISTRY_URL ?? 'http://127.0.0.1:8081',
});
const serde = new SchemaRegistrySerde(client);
const subject = 'orders-value';
const orders = schemaRegistry<Order>(serde, { subject, reader: { subject, version: 2 }, version: 2 });
const upgrade = endpoint<Frame, Frame>('direct:upgrade');
const camel = new CamelContext();
camel
  .from(upgrade)
  .errorHandler({ maximumRedeliveries: 2, redeliveryDelay: 50 })
  .unmarshal(orders)
  .process((ex) => console.log(ex.properties.CamelSchemaRegistryId, ex.body?.currency))
  .marshal(orders);

await camel.start();
try {
  const old = await serde.encodeVersion(subject, 1, { id: 'A' });
  const current = await camel.requestBody(upgrade, old);
  console.log((await serde.decode(current))?.value); // { id: 'A', currency: 'EUR' }
} finally {
  await camel.stop();
}
```

- `unmarshal` reads the writer ID from each frame. Set `reader` to resolve a fixed subject and version. Supply `validate(value)` to check the resolved value and return a typed body. A failed lookup or validation leaves the frame available for redelivery.
- `marshal` uses `version` to write an existing schema. To register a schema as you write, use `{ subject, schema: { schemaType: 'JSON', schema: '{"type":"integer"}' } }` instead. Set `messageName` to select a fully qualified Protobuf message.
- Exchange properties keep the incoming `CamelSchemaRegistryId`, `CamelSchemaRegistryType`, optional `CamelSchemaRegistryMessageName` and resolved `CamelSchemaRegistryReader` (`subject`, `version`, `id`) through the write.
- A Kafka tombstone passes through as `null` and sets `CamelSchemaRegistryTombstone` to `true`. A framed JSON or Avro null sets it to `false`. On output, `null` always means a tombstone. For a schema with a top-level null value, use `validate` to map that value to a distinct application record before writing.

## Run a YAML route

From the project directory, build once and try the included files.

```sh
npm run build
node dist/cli.js validate examples/greeting.yaml
node dist/cli.js request examples/greeting.yaml direct:greet Ada --header language=es
node dist/cli.js run examples/http.yaml --port 8080
```

The request prints `Hola, Ada!`. The service returns `Hello, Sam!` at [http://127.0.0.1:8080/hello/Sam](http://127.0.0.1:8080/hello/Sam). Press Ctrl+C for a graceful shutdown. The installed package exposes the same commands through `camel-ts`.

Load a trusted YAML file with `loadYaml(source, options)` from `camel-typescript/yaml`. It returns a stopped context, ready for extra TypeScript routes, beans and components. Use `--property name=value` for endpoint placeholders, `--json` for a JSON request body and `--duration 1000` for a timed run in milliseconds.

## Development

| Command                  | What it checks                                                                          |
| ------------------------ | --------------------------------------------------------------------------------------- |
| `npm test`               | Strict compilation, type contracts, routing, concurrency, HTTP, files, YAML and the CLI |
| `npm run test:registry`  | Local HTTP registry, schema evolution and retries with the optional registry package     |
| `npm run test:reference` | Equivalent routes on Apache Camel 4.22.3 and TypeScript, using Maven and JDK 17+        |
| `npm run test:package`   | Fresh install from an npm archive, declarations, examples and executable                |
| `npm run test:coverage`  | Local Node.js coverage report                                                           |
| `npm run check`          | Formatting, full test suite and package installation                                    |

The [reference program](reference/Reference.java) and [comparison script](reference/compare.mjs) exercise the behaviors listed in [Features](FEATURES.md#reference-checks).
