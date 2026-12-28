# Camel messaging, queue and YAML guide

[Quick start](README.md) · [Queues](#bound-a-work-queue) · [Beam windows](#route-event-time-updates-from-beam) · [YAML routes](#run-a-yaml-route) · [Development](#development)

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
