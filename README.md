# Camel TypeScript — Message routing and integration for Node.js

Route messages between files, HTTP services and in-process queues. This independent implementation of the [Apache Camel routing model](https://camel.apache.org/manual/architecture.html) supports typed routes in TypeScript and YAML routes through `camel-ts`.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/camel-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/camel-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

From the checkout, run the [order example](examples/orders.ts) to split an order into two reservations and route a receipt for 5,500 cents.

```sh
npm ci
npm run demo
```

To try a typed request and reply, save this as `hello.mts` in the built checkout and run `node --experimental-strip-types hello.mts`.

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

The route replies with `Hello, Ada!`. TypeScript checks the input and infers the reply from `endpoint<Input, Reply>()`. For another project, install the archive produced by `npm pack`.

<details>
<summary>Route orders with retries and duplicate detection</summary>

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

</details>

[Messaging guide](GUIDE.md) · [YAML greeting](examples/greeting.yaml) · [HTTP route](examples/http.yaml) · [Development](GUIDE.md#development)
