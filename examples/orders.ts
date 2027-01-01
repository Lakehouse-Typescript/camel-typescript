// Run `npm run demo` from the repository root.

import { CamelContext, deadLetterChannel, endpoint, header, type Exchange } from 'camel-typescript';

interface Order {
  id: string;
  items: { sku: string; price: number; quantity: number }[];
}
interface Receipt {
  order: string;
  total: number;
}

const checkout = endpoint<Order, Receipt>('direct:checkout');
const context = new CamelContext();
context
  .from(checkout)
  .routeId('checkout')
  .errorHandler(deadLetterChannel('mock:invalid', { useOriginalMessage: true }))
  .validate((ex) => ex.body.items.length > 0, 'An order needs at least one item')
  .setHeader('orderId', (ex) => ex.body.id)
  .split(
    (ex) => ex.body.items,
    (item) => item.transform(({ sku, quantity }) => ({ sku, quantity })).to('seda:reserve'),
  )
  .transform((order) => ({
    order: order.id,
    total: order.items.reduce((sum, item) => sum + item.price * item.quantity, 0),
  }))
  .choice((c) =>
    c
      .when(
        (ex) => ex.body.total >= 10000,
        (r) => r.to('mock:review'),
      )
      .otherwise((r) => r.to('mock:approved')),
  );

context
  .from<{ sku: string; quantity: number }>('seda:reserve?concurrentConsumers=2')
  .routeId('reserve')
  .idempotentConsumer((ex) => [header('orderId')(ex), ex.body.sku].join('/'))
  .to('mock:inventory');

await context.start();
try {
  const reply: Exchange<Receipt> = await context.request(checkout, {
    id: 'A-17',
    items: [
      { sku: 'book', price: 2500, quantity: 2 },
      { sku: 'pencil', price: 125, quantity: 4 },
    ],
  });
  await context.awaitIdle();
  console.log(reply.body);
  console.log('Reservations', context.getMockEndpoint('mock:inventory').bodies);
} finally {
  await context.stop();
}
