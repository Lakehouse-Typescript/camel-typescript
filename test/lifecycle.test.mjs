import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { CamelContext, Exchange, QueueFullError, TimeoutError } from 'camel-typescript';

test('concurrent lifecycle calls join, guard route edits, drain in-flight work and restart', async () => {
  const c = new CamelContext();
  const gate = Promise.withResolvers();
  const route = c.from('direct:in');
  route.process(() => gate.promise).to('mock:result');
  await assert.rejects(c.sendBody('direct:in', 1), /Start the context/);
  await Promise.all([c.start(), c.start()]);
  assert.equal(c.status, 'started');
  assert.throws(() => route.to('mock:late'), /stopped/);
  assert.throws(() => c.from('direct:also-late'), /stopped/);
  const pending = c.sendBody('direct:in', 1);
  const stops = Promise.all([c.stop(), c.stop()]);
  assert.equal(c.status, 'stopping');
  await assert.rejects(c.sendBody('direct:in', 2), /Start/);
  gate.resolve();
  await Promise.all([pending, stops]);
  assert.equal(c.status, 'stopped');
  await c.start();
  await c.sendBody('direct:in', 3);
  await c[Symbol.asyncDispose]();
  assert.deepEqual(c.getMockEndpoint('mock:result').bodies, [1, 3]);
  assert.equal(c.routes[0].stats.completed, 2);
});

test('custom consumers and producers, startup rollback and recovery', async (t) => {
  let emit,
    attempt = 0,
    stopped = 0;
  const c = new CamelContext({ properties: { name: 'trigger' } });
  t.after(() => c.stop());
  c.registerComponent('events', {
    start(uri, consume) {
      if (uri.path === 'broken' && attempt++ === 0) throw new Error('startup failed');
      if (uri.path === 'trigger') emit = consume;
      return () => {
        stopped++;
      };
    },
    produce(uri, ex) {
      ex.body = uri.path + ex.body;
    },
  });
  c.from('events:{{name}}').to('events:out-').to('mock:done');
  c.from('events:broken').stop();
  await assert.rejects(c.start(), /startup failed/);
  assert.equal(stopped, 1);
  assert.equal(c.status, 'stopped');
  await c.start();
  await emit(new Exchange('ok'));
  assert.deepEqual(c.getMockEndpoint('mock:done').bodies, ['out-ok']);
  await c.stop();
  assert.equal(stopped, 3);
});

test('invalid routes and endpoint options fail before consumers start', async () => {
  for (const [configure, pattern] of [
    [
      (c) => {
        c.from('direct:a');
        c.from('direct:a');
      },
      /Duplicate consumer/,
    ],
    [
      (c) => {
        c.from('direct:a').routeId('x');
        c.from('direct:b').routeId('x');
      },
      /Duplicate route id/,
    ],
    [(c) => c.from('direct:a').to('direct:missing'), /no consumer/],
    [(c) => c.from('direct:a').to('bean:missing'), /Unknown bean/],
    [(c) => c.from('direct:{{missing}}'), /Missing property/],
    [
      (c) =>
        c.from('direct:a').filter(
          () => true,
          (r) => r.to('missing:other'),
        ),
      /Unknown producer/,
    ],
    [(c) => c.from('timer:t?period=0'), /period/],
    [(c) => c.from('seda:a?concurrentConsumers=2.4'), /integer/],
    [(c) => c.from('seda:a?size=4&size=5'), /Duplicate/],
    [(c) => c.from('file:input?noop=true&delete=true'), /Choose/],
    [(c) => c.from('direct:in').to('file:out?fileExist=oops'), /fileExist/],
    [(c) => c.from('direct:a').to('seda:a?discardWhenFull=true&blockWhenFull=true'), /Choose/],
    [(c) => c.from('direct:a').to('seda:a?blockWhenFull=yes'), /true or false/],
    [(c) => c.from('direct:a').to('mock:x?oops=true'), /Unknown mock option/],
    [(c) => c.from('unknown:a'), /Unknown consumer/],
    [(c) => c.from('bad'), /Invalid endpoint/],
  ]) {
    const c = new CamelContext();
    configure(c);
    assert.throws(() => c.validate(), pattern);
    await assert.rejects(c.start(), pattern);
    assert.equal(c.status, 'stopped');
  }
});

test('route recursion has an explicit depth limit and aborting a delay unwinds the route', async (t) => {
  const c = new CamelContext({ maxRouteDepth: 5 });
  t.after(() => c.stop());
  c.from('direct:recursive').to('direct:recursive');
  c.from('direct:delay').delay(30_000).to('mock:after');
  await c.start();
  await assert.rejects(c.request('direct:recursive', null), /Maximum route depth/);
  assert.equal(c.routes[0].stats.inFlight, 0);
  const abort = new AbortController();
  const delivery = c.request('direct:delay', null, {}, abort.signal);
  await sleep(2);
  abort.abort();
  await assert.rejects(delivery, { name: 'AbortError' });
  assert.equal(c.getMockEndpoint('mock:after').receivedCounter, 0);
});

test('SEDA limits concurrency, preserves queued order, supports blocking offers and drains on shutdown', async (t) => {
  const gate = Promise.withResolvers();
  const c = new CamelContext();
  t.after(() => {
    gate.resolve();
    return c.stop();
  });
  const visited = [];
  c.from('seda:tasks?size=1&concurrentConsumers=2')
    .process(async (ex) => {
      visited.push(ex.body);
      await gate.promise;
    })
    .transform((x) => x * 2)
    .to('mock:received');
  await c.start();
  for (const i of [1, 2, 3]) await c.sendBody('seda:tasks', i);
  assert.deepEqual(visited, [1, 2]);
  assert.equal(c.queueSize('seda:tasks'), 1);
  await assert.rejects(c.sendBody('seda:tasks', 4), QueueFullError);
  await c.sendBody('seda:tasks?discardWhenFull=true', 5);
  await assert.rejects(c.sendBody('seda:tasks?blockWhenFull=true&offerTimeout=10', 6), TimeoutError);
  const result = c.requestBody('seda:tasks?blockWhenFull=true', 7);
  const done = c.stop();
  gate.resolve();
  assert.equal(await result, 14);
  await done;
  assert.deepEqual(visited, [1, 2, 3, 7]);
  assert.deepEqual(c.getMockEndpoint('mock:received').bodies, [2, 4, 6, 14]);
});

test('SEDA removes timed-out jobs before execution and reports fire-and-forget failures', async (t) => {
  const errors = [],
    seen = [];
  const gate = Promise.withResolvers();
  const c = new CamelContext({ onError: (error, ex) => errors.push([error.message, ex.body]) });
  t.after(() => {
    gate.resolve();
    return c.stop();
  });
  c.from('seda:q').process(async (ex) => {
    seen.push(ex.body);
    if (ex.body === 1) await gate.promise;
    if (ex.body === 3) throw new Error('background');
  });
  await c.start();
  await c.sendBody('seda:q', 1);
  await assert.rejects(c.requestBody('seda:q?timeout=10', 2), /reply timed out/);
  assert.equal(c.queueSize('seda:q'), 0);
  await c.requestBody('seda:q?waitForTaskToComplete=Never', 3);
  gate.resolve();
  await c.awaitIdle();
  assert.deepEqual(seen, [1, 3]);
  assert.deepEqual(errors, [['background', 3]]);
  await assert.rejects(c.sendBody('seda:q?waitForTaskToComplete=Always', 3), /background/);
  await assert.rejects(c.sendBody('seda:missing', 1), /No consumer/);
  await c.sendBody('seda:missing?discardIfNoConsumers=true', 1);
  await c.sendBody('direct:missing?failIfNoConsumers=false', 1);
});

test('timer metadata, repeat count, background errors and shutdown', async (t) => {
  const errors = [];
  const c = new CamelContext({ onError: (e) => errors.push(e.message) });
  t.after(() => c.stop());
  c.from('timer:tick?delay=-1&period=2&repeatCount=3')
    .setBody((ex) => ex.properties.CamelTimerCounter)
    .process((ex) => {
      if (ex.body === 2) throw new Error('missed tick');
    })
    .to('mock:timer');
  await c.start();
  const mock = c.getMockEndpoint('mock:timer');
  await mock.waitForCount(2);
  await sleep(15);
  assert.deepEqual(mock.bodies, [1, 3]);
  assert.deepEqual(errors, ['missed tick']);
  assert.equal(mock.received[0].properties.CamelTimerName, 'tick');
  assert.ok(mock.received[0].headers.CamelTimerFiredTime instanceof Date);
  await c.stop();
  assert.equal(c.routes[0].stats.received, 3);
});

test('shutdown releases every registered consumer, including when one close fails', async () => {
  const c = new CamelContext();
  let closes = 0;
  c.registerComponent('events', {
    start(uri) {
      return () => {
        closes++;
        if (uri.path === 'fail') throw new Error('close failed');
      };
    },
  });
  c.from('events:ok');
  c.from('events:fail');
  await c.start();
  await assert.rejects(c.stop(), AggregateError);
  assert.equal(closes, 2);
  assert.equal(c.status, 'stopped');
});
