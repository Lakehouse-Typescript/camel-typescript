# Camel TypeScript - Route messages between APIs, files and queues

Connect files, HTTP services and in-process queues with routes that run in Node.js. Write a typed route in TypeScript or run a YAML route with `camel-ts`. This independent implementation follows the [Apache Camel routing model](https://camel.apache.org/manual/architecture.html).

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/camel-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/camel-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Follow [one order](examples/orders.ts) through checkout and inventory. Run the demo from the repository root.

```sh
npm ci
npm run demo
```

The checkout route returns a receipt for order `A-17` totaling `5500` cents. The inventory route reserves two books and four pencils.

### Send a typed request

Save this as `hello.mts` in the repository root and run `node --experimental-strip-types hello.mts`.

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

The route turns `{ name: 'Ada' }` into `Hello, Ada!`. With `endpoint<Input, Reply>()`, TypeScript checks the request and knows the reply is a string.

To use the library in another project, run `npm pack` here and install the resulting archive there.

<details>
<summary>Route orders with retries and duplicate detection</summary>

Orders of 10,000 cents or more go to review. The `choice` step takes the first matching branch, so the order for 5,500 cents goes straight to `mock:accepted`.

Put route-level settings immediately after `from`. Use `transform` to replace a message body and `process` to work with the whole exchange.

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

</details>

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `camel-ts`.

Try `node dist/cli.js request examples/greeting.yaml direct:greet Ada --header language=es`. The route selects `Hola, Ada!`. Leave off the header to compare the default branch.

[Messaging guide](GUIDE.md) · [Schema Registry](GUIDE.md#upgrade-schema-registry-messages) · [YAML greeting](examples/greeting.yaml) · [HTTP route](examples/http.yaml) · [Development](GUIDE.md#development)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `camel-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `camel-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/camel-ts" --version
```
