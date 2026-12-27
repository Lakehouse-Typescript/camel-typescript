# Camel TypeScript

Route messages between files, HTTP services and in-process queues. Use TypeScript to describe the message at each step, or load a route from YAML and run it with the `camel-ts` CLI.

[Quick start](#quick-start) · [Route orders](examples/orders.ts) · [YAML greeting](examples/greeting.yaml) · [HTTP route](examples/http.yaml) · [Features](FEATURES.md) · [Development](#development)

This independent implementation follows the [Apache Camel routing model](https://camel.apache.org/manual/architecture.html). The runtime uses Node.js 22.15+ and ES modules. The TypeScript entry point uses Node built-ins. The YAML entry point and CLI use the `yaml` package.

## Quick start

In the project directory, run the order example.

```sh
npm ci
npm run demo
```

The example splits order A-17 into two inventory reservations, calculates a total of **5,500 cents** and routes the receipt for approval. [Read the complete route](examples/orders.ts).

For a separate project, run `npm pack` here and install the resulting archive with `npm install /path/to/camel-typescript-0.1.0.tgz`. TypeScript projects can add `@types/node` as a development dependency. Save the following as `hello.mts` and run `node --experimental-strip-types hello.mts`.

```ts
import { CamelContext, endpoint } from 'camel-typescript';

const greet = endpoint<{ name: string }, string>('direct:greet');
const camel = new CamelContext();

camel
  .from(greet)
  .routeId('greeting')
  .transform((person) => `Hello, ${person.name}!`)
  .to('mock:greetings');

await camel.start();
try {
  const reply = await camel.requestBody(greet, { name: 'Ada' });
  console.log(reply); // Hello, Ada!
} finally {
  await camel.stop();
}
```

`endpoint<Input, Reply>()` describes a contract between a caller and a route. TypeScript checks the input and infers the reply. Use `validate` for checks on data received at runtime.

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

## Route orders with retries

Use `transform` to compute a new body, `process` to work with the exchange, and a choice to run the first matching branch. Route-level settings go immediately after `from`.

```ts
import { CamelContext, deadLetterChannel, header } from 'camel-typescript';

type Order = { id: string; cents: number };
const camel = new CamelContext();

camel
  .from<Order>('direct:orders')
  .routeId('orders')
  .errorHandler(
    deadLetterChannel('mock:failed', {
      maximumRedeliveries: 2,
      redeliveryDelay: 20,
      backOffMultiplier: 2,
      useOriginalMessage: true,
    }),
  )
  .setHeader('orderId', (ex) => ex.body.id)
  .idempotentConsumer(header('orderId'))
  .validate((ex) => Number.isSafeInteger(ex.body.cents) && ex.body.cents > 0)
  .choice((c) =>
    c
      .when(
        (ex) => ex.body.cents >= 10000,
        (r) => r.to('mock:review'),
      )
      .otherwise((r) => r.to('mock:accepted')),
  );

await camel.start();
try {
  const accepted = camel.getMockEndpoint<Order>('mock:accepted');
  accepted.expectedMessageCount(1).expectedHeaderReceived('orderId', 'A-17');
  await camel.sendBody('direct:orders', { id: 'A-17', cents: 5500 });
  await accepted.assertIsSatisfied();
  console.log(camel.routes[0]?.stats);
} finally {
  await camel.stop();
}
```

Redelivery reruns the step that raised the exception. The dead-letter route can read `exchange.properties.CamelExceptionCaught`. The default idempotent repository reserves keys as messages enter the step and confirms them on successful completion. Supply an `IdempotentRepository` to share reservations across processes.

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
| `npm run test:reference` | Equivalent routes on Apache Camel 4.22.3 and TypeScript, using Maven and JDK 17+        |
| `npm run test:package`   | Fresh install from an npm archive, declarations, examples and executable                |
| `npm run test:coverage`  | Local Node.js coverage report                                                           |
| `npm run check`          | Formatting, full test suite and package installation                                    |

The [reference program](reference/Reference.java) and [comparison script](reference/compare.mjs) exercise the behaviors listed in [Features](FEATURES.md#reference-checks).

## License

[Apache License 2.0](LICENSE) · [Notice](NOTICE)
