import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CamelContext,
  CircuitOpenError,
  ThrottledError,
  MemoryIdempotentRepository,
  header,
  simple,
} from 'camel-typescript';

test('routing slips use each preceding result and retry only the failing hop', async (t) => {
  const c = new CamelContext();
  t.after(() => c.stop());
  let attempts = 0;
  c.from('direct:enter').errorHandler({ maximumRedeliveries: 1 }).routingSlip(header('slip'));
  c.from('direct:first').setBody(simple('1-${body}'));
  c.from('direct:second')
    .process(() => {
      if (attempts++ === 0) throw new Error('retry');
    })
    .setBody(simple('2-${body}'));
  await c.start();
  const ex = await c.request('direct:enter', 'msg', { slip: 'direct:first, direct:second' });
  assert.equal(ex.body, '2-1-msg');
  assert.equal(ex.properties.CamelSlipEndpoint, 'direct:second');
  assert.equal(c.routes[1].stats.received, 1);
  assert.equal(c.routes[2].stats.received, 2);
});

test('round robin distributes parallel deliveries, failover rolls back failed reservations and message changes', async (t) => {
  const c = new CamelContext();
  t.after(() => c.stop());
  const repo = new MemoryIdempotentRepository();
  c.from('direct:pool').loadBalance(['mock:a', 'mock:b', 'mock:c']);
  c.from('direct:primary')
    .idempotentConsumer(header('id'), { repository: repo })
    .setHeader('dirty', true)
    .setBody('partial')
    .throwException(new Error('down'));
  c.from('direct:backup').setBody(simple('backup-${body}'));
  c.from('direct:write').loadBalance(['direct:primary', 'direct:backup'], 'failover');
  c.from('direct:outage').loadBalance(['direct:primary', 'direct:primary'], 'failover');
  await c.start();
  await Promise.all(Array.from({ length: 9 }, (_, i) => c.sendBody('direct:pool', i)));
  assert.deepEqual(c.getMockEndpoint('mock:a').bodies, [0, 3, 6]);
  assert.deepEqual(c.getMockEndpoint('mock:b').bodies, [1, 4, 7]);
  assert.deepEqual(c.getMockEndpoint('mock:c').bodies, [2, 5, 8]);
  const ex = await c.request('direct:write', 'input', { id: 'x' });
  assert.equal(ex.body, 'backup-input');
  assert.equal(ex.headers.dirty, undefined);
  assert.equal(repo.size, 0);
  await assert.rejects(
    c.request('direct:outage', 'input', { id: 'x' }),
    (e) => e instanceof AggregateError && e.errors.length === 2,
  );
});

test('circuit opens after consecutive failures, permits one probe and recovers', async (t) => {
  const c = new CamelContext();
  t.after(() => c.stop());
  const entered = Promise.withResolvers(),
    gate = Promise.withResolvers();
  let calls = 0;
  c.from('direct:remote').process(async (ex) => {
    if (++calls <= 2) throw new Error('offline');
    entered.resolve();
    await gate.promise;
    ex.body = 'online';
  });
  c.from('direct:protected').circuitBreaker('direct:remote', {
    failureThreshold: 2,
    resetTimeout: 0,
    fallback: (body, err) => (err instanceof CircuitOpenError ? 'busy' : 'cached-' + body),
  });
  await c.start();
  const first = await c.request('direct:protected', 'A');
  assert.equal(first.body, 'cached-A');
  assert.equal(first.properties.CamelResponseState, 'CLOSED');
  const second = await c.request('direct:protected', 'B');
  assert.equal(second.properties.CamelResponseState, 'OPEN');
  const probe = c.request('direct:protected', 'C');
  await entered.promise;
  const extra = await c.request('direct:protected', 'D');
  assert.equal(extra.body, 'busy');
  assert.equal(extra.properties.CamelResponseShortCircuited, true);
  assert.equal(extra.properties.CamelResponseFromFallback, true);
  assert.equal(calls, 3);
  gate.resolve();
  const recovered = await probe;
  assert.equal(recovered.properties.CamelResponseState, 'CLOSED');
  assert.equal(recovered.properties.CamelResponseSuccessfulExecution, true);
  assert.equal(await c.requestBody('direct:protected', 'E'), 'online');
});

test('late success cannot close a newer open circuit; restart resets breaker state', async (t) => {
  const c = new CamelContext();
  t.after(() => c.stop());
  const gate = Promise.withResolvers(),
    entered = Promise.withResolvers();
  c.from('direct:remote').process(async (ex) => {
    if (ex.body === 'fail') throw new Error('broken');
    entered.resolve();
    await gate.promise;
  });
  c.from('direct:in').circuitBreaker('direct:remote', { failureThreshold: 1 });
  await c.start();
  const slow = c.requestBody('direct:in', 'slow');
  await entered.promise;
  await assert.rejects(c.requestBody('direct:in', 'fail'), /broken/);
  gate.resolve();
  await slow;
  await assert.rejects(c.requestBody('direct:in', 'next'), CircuitOpenError);
  await c.stop();
  await c.start();
  assert.equal(await c.requestBody('direct:in', 'next'), 'next');
});

test('throttle rejects excess traffic or waits for rolling-window capacity', async (t) => {
  const c = new CamelContext();
  t.after(() => c.stop());
  c.from('direct:limit').throttle(2, { timePeriodMillis: 60000, rejectExecution: true }).to('mock:limited');
  c.from('direct:slow').throttle(1, { timePeriodMillis: 20 }).to('mock:slow');
  await c.start();
  const attempts = await Promise.allSettled([1, 2, 3].map((i) => c.sendBody('direct:limit', i)));
  assert.equal(attempts.filter((x) => x.status === 'fulfilled').length, 2);
  assert.ok(attempts[2].reason instanceof ThrottledError);
  const start = performance.now();
  await Promise.all([1, 2, 3].map((i) => c.sendBody('direct:slow', i)));
  assert.ok(performance.now() - start >= 39);
  assert.equal(c.getMockEndpoint('mock:slow').receivedCounter, 3);
});
