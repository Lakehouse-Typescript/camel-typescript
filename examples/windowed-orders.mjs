import assert from 'node:assert/strict';
import { Pipeline, TestStream, afterCount, fixedWindows, kv, sum } from 'beam-typescript';
import { CamelContext, body } from 'camel-typescript';

const orders = new TestStream()
  .add(kv('west', 12), 1000)
  .add(kv('west', 8), 3000)
  .add(kv('west', 5), 2000)
  .advanceWatermarkTo(10_000)
  .add(kv('west', 4), 8000);

const totals = new Pipeline()
  .stream(orders)
  .windowInto(fixedWindows(10_000), {
    early: afterCount(2),
    allowedLateness: 5000,
    accumulation: 'accumulating',
  })
  .combinePerKey(sum());

const camel = new CamelContext();
const latest = new Map();
camel.from('direct:revenue').split(
  body(),
  (route) =>
    route.process(
      ({
        body: {
          value: [store, amount],
          window,
          pane,
        },
      }) => {
        // Every accumulating pane replaces the previous total for the same store and window.
        const key = store + '/' + window.start;
        latest.set(key, amount);
        console.log(key, pane.timing, amount);
      },
    ),
  { lookahead: false, stopOnException: true },
);

await camel.start();
try {
  await camel.sendBody('direct:revenue', totals.iterateWindowed());
  assert.deepEqual([...latest], [['west/0', 29]]);
} finally {
  await camel.stop();
}
