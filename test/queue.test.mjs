import test from 'node:test';
import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import { CamelContext } from 'camel-typescript';

test('one consumer delivers each batch in FIFO order after the queue empties', async () => {
  const context = new CamelContext();
  const seen = [];
  context.from('seda:batch?size=64').process((exchange) => {
    seen.push(exchange.body);
  });
  await context.start();
  try {
    for (let batch = 0; batch < 3; batch++) {
      const values = Array.from({ length: 40 }, (_, i) => batch * 40 + i);
      const replies = await Promise.all(values.map((value) => context.requestBody('seda:batch', value)));
      assert.deepEqual(replies, values);
      assert.equal(context.queueSize('seda:batch'), 0);
    }
    assert.deepEqual(
      seen,
      Array.from({ length: 120 }, (_, i) => i),
    );
  } finally {
    await context.stop();
  }
});

test('a cancelled producer passes its newly available queue slot to the next waiter', async () => {
  const context = new CamelContext();
  const gate = Promise.withResolvers();
  const seen = [];
  context.from('seda:orders?size=1').process(async (exchange) => {
    seen.push(exchange.body);
    await gate.promise;
  });
  await context.start();
  const queued = new AbortController();
  const waiting = new AbortController();
  const last = new AbortController();
  const endpoint = 'seda:orders?blockWhenFull=true';
  await context.sendBody(endpoint, 1);
  const pending = [queued, waiting, last].map((controller, i) =>
    context.requestBody(endpoint, i + 2, {}, controller.signal),
  );
  const replies = Promise.allSettled(pending);
  try {
    await setImmediate();
    assert.equal(context.queueSize(endpoint), 1);
    queued.abort();
    waiting.abort();
    await setImmediate();
    assert.equal(context.queueSize(endpoint), 1);
    gate.resolve();
    const outcomes = await replies;
    assert.deepEqual(
      outcomes.map((r) => r.status),
      ['rejected', 'rejected', 'fulfilled'],
    );
    assert.equal(outcomes[2].value, 4);
    assert.deepEqual(seen, [1, 4]);
  } finally {
    for (const controller of [queued, waiting, last]) controller.abort();
    gate.resolve();
    await replies;
    await context.stop();
  }
});
