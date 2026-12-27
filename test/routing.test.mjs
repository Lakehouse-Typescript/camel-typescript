import { test } from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  CamelContext,
  Exchange,
  ValidationError,
  MemoryIdempotentRepository,
  TimeoutError,
  body,
  collectBodies,
  constant,
  deadLetterChannel,
  endpoint,
  header,
  exchangeProperty,
  simple,
  simplePredicate,
  tokenize,
} from 'camel-typescript';

function context(t, options = {}) {
  const ctx = new CamelContext(options);
  t.after(() => ctx.stop());
  return ctx;
}

test('route typed endpoints, preserve exchange identity across direct and isolate mock messages', async (t) => {
  const input = endpoint('direct:{{source}}');
  const ctx = context(t, { properties: { source: 'in' } });
  let first;
  ctx
    .from(input)
    .routeId('orders')
    .setProperty('id', header('Request-Id'))
    .process((ex) => {
      first = ex;
    })
    .to('direct:nested')
    .setHeader('X-Name', constant('A'))
    .to('mock:orders')
    .process((ex) => {
      ex.body.total = 0;
      ex.headers['x-name'] = 'B';
    });
  ctx
    .from('direct:nested')
    .setBody((ex) => ({ total: ex.body * 2 }))
    .setHeader('receipt', simple('id-${exchangeProperty.id}'));
  const mock = ctx
    .getMockEndpoint('mock:orders')
    .expectedBodiesReceived({ total: 8 })
    .expectedHeaderReceived('X-NAME', 'A');
  await ctx.start();
  const result = await ctx.createProducerTemplate().request(input, 4, { 'request-ID': 7 });
  assert.equal(result, first);
  assert.equal(result.properties.CamelRouteId, 'orders');
  assert.equal(result.headers.receipt, 'id-7');
  assert.equal(result.headers['X-Name'], 'B');
  assert.equal(Object.keys(result.headers).length, 3);
  await ctx.assertIsSatisfied();
  assert.equal(mock.receivedCounter, 1);
  mock.reset().expectedMessageCount(0);
  await mock.assertIsSatisfied();
  await assert.rejects(mock.waitForCount(1, 5), TimeoutError);
});

test('Simple supports indexed paths, headers, nulls, typed comparisons and boolean precedence', () => {
  const ex = new Exchange({ orders: [{ qty: 12 }], 'a-b': 5 }, { Tier: 'GOLD', source: 'a || b' });
  ex.properties.value = 7;
  assert.equal(simple('${body.orders[0].qty}')(ex), 12);
  assert.equal(simple("${body['a-b']}")(ex), 5);
  assert.equal(simple("${header['tier']}:${exchangeProperty.value}")(ex), 'GOLD:7');
  assert.equal(simple('${body.missing}')(ex), undefined);
  assert.equal(exchangeProperty('value')(ex), 7);
  assert.equal(body()(ex), ex.body);
  for (const condition of [
    "${header.tier} =~ 'gold' && ${body.orders[0].qty} > 9",
    "${body.orders[0].qty} >= 12 && ${header.source} == 'a || b'",
    '${header.other} == null || ${body} == null && false',
    "${header.tier} in 'NEW,GOLD'",
    "${header.tier} regex '[A-Z]+'",
    "${header.tier} startsWith 'GO' && ${header.tier} endsWith 'LD'",
    "${header.source} contains '||' && ${header.tier} !contains 'z'",
    "${header.tier} !in 'SILVER,BRONZE' && ${header.tier} !regex 'G'",
    "${header.tier} !~ 'silver' && ${header.tier} != null",
  ])
    assert.equal(simplePredicate(condition)(ex), true, condition);
  assert.equal(simplePredicate('${header.missing} > 5')(ex), false);
  assert.throws(() => simple('${bad.name}'), /Unsupported/);
  assert.throws(() => simple('${body'), /Unclosed/);
  assert.throws(() => simplePredicate('${body} near 12'), /predicate/);
});

test('choice, nested filter, loop, dynamic routing, properties, validation and stop', async (t) => {
  const ctx = context(t);
  ctx
    .from('direct:start')
    .validate((ex) => typeof ex.body === 'string')
    .choice((c) =>
      c
        .when(simplePredicate("${header.tier} == 'gold'"), (r) => r.setHeader('dest', 'fast'))
        .otherwise((r) => r.setHeader('dest', 'normal')),
    )
    .filter(
      (ex) => ex.body.length > 1,
      (r) => r.loop(2, (s) => s.setBody(simple('${body}${exchangeProperty.CamelLoopIndex}'))),
    )
    .toD('mock:${header.dest}')
    .filter((ex) => ex.headers.dest === 'fast')
    .removeHeaders('x-*')
    .removeHeader('dest')
    .setProperty('tmp', true)
    .removeProperty('tmp')
    .to('mock:final')
    .stop()
    .to('mock:never');
  await ctx.start();
  const result = await ctx.request('direct:start', 'ab', { tier: 'gold', 'X-b': 1, 'x-A': 2 });
  assert.deepEqual({ ...result.headers }, { tier: 'gold' });
  assert.equal(result.properties.tmp, undefined);
  assert.equal(result.routeStopped, true);
  await ctx.sendBody('direct:start', 'c');
  assert.deepEqual(ctx.getMockEndpoint('mock:fast').bodies, ['ab01']);
  assert.deepEqual(ctx.getMockEndpoint('mock:normal').bodies, ['c']);
  assert.deepEqual(ctx.getMockEndpoint('mock:final').bodies, ['ab01']);
  assert.deepEqual(ctx.getMockEndpoint('mock:never').bodies, []);
  await assert.rejects(ctx.requestBody('direct:start', 42), ValidationError);
});

test('parallel split respects concurrency and aggregates in source order', async (t) => {
  const ctx = context(t);
  let active = 0,
    peak = 0;
  ctx.from('direct:split').split(
    tokenize(','),
    (r) =>
      r
        .process(async (ex) => {
          peak = Math.max(++active, peak);
          assert.equal(ex.properties.CamelSplitSize, 4);
          assert.equal(ex.properties.CamelSplitComplete, ex.properties.CamelSplitIndex === 3);
          await sleep(Number(ex.body));
          active--;
        })
        .transform(Number)
        .setHeader('local', 1),
    { concurrency: 2, aggregationStrategy: collectBodies },
  );
  ctx.from('direct:plain').split(body(), (r) => r.setBody('child').to('mock:split'));
  await ctx.start();
  assert.deepEqual(await ctx.requestBody('direct:split', '20,5,3,1'), [20, 5, 3, 1]);
  assert.equal(peak, 2);
  const original = ['a', 'b'];
  assert.equal(await ctx.requestBody('direct:plain', original), original);
  assert.equal(await ctx.requestBody('direct:plain', null), null);
  assert.deepEqual(ctx.getMockEndpoint('mock:split').bodies, ['child', 'child']);
});

test('split failures respect stopOnException and apply redelivery only at the failed child', async (t) => {
  const ctx = context(t);
  const seen = [];
  for (const stop of [true, false]) {
    ctx
      .from('direct:' + stop)
      .errorHandler({ maximumRedeliveries: 1 })
      .split(
        body(),
        (s) =>
          s.process((ex) => {
            seen.push(ex.body);
            if (ex.body === 2) throw new Error('child failure');
          }),
        { stopOnException: stop },
      );
  }
  await ctx.start();
  await assert.rejects(ctx.sendBody('direct:true', [1, 2, 3]), /child failure/);
  assert.deepEqual(seen, [1, 2, 2]);
  seen.length = 0;
  await assert.rejects(ctx.sendBody('direct:false', [1, 2, 3]), /child failure/);
  assert.deepEqual(seen, [1, 2, 2, 3]);
});

test('multicast, recipient list, wire tap and enrich use independent envelopes', async (t) => {
  const ctx = context(t);
  ctx.from('direct:left').setHeader('left', true).setBody(simple('L-${body}'));
  ctx
    .from('direct:right')
    .validate((ex) => !ex.headers.left)
    .setBody(simple('R-${body}'));
  ctx
    .from('direct:both')
    .wireTap('mock:tap', (ex) => {
      ex.headers.tap = true;
    })
    .multicast(['direct:left', 'direct:right'], { parallelProcessing: true });
  ctx.from('direct:targets').recipientList(header('uris'), { aggregationStrategy: collectBodies });
  ctx.from('direct:merge').enrich('direct:left', (a, b) => [a, b]);
  await ctx.start();
  const both = await ctx.request('direct:both', 'hi');
  assert.equal(both.body, 'R-hi');
  assert.equal(both.headers.tap, undefined);
  const tap = ctx.getMockEndpoint('mock:tap');
  await tap.waitForCount(1);
  assert.equal(tap.received[0].pattern, 'InOnly');
  assert.equal(tap.received[0].headers.tap, true);
  assert.deepEqual(tap.bodies, ['hi']);
  assert.deepEqual(await ctx.requestBody('direct:targets', 'z', { uris: 'direct:left, direct:right' }), [
    'L-z',
    'R-z',
  ]);
  assert.deepEqual(await ctx.requestBody('direct:merge', 'z'), ['z', 'L-z']);
});

test('aggregate by key, flush by size and idle timeout, optionally drain on stop', async (t) => {
  const ctx = context(t);
  const output = ctx.getMockEndpoint('mock:out');
  ctx
    .from('direct:batch')
    .aggregate(
      header('key'),
      { completionSize: 2, completionTimeout: 60, forceCompletionOnStop: true },
      (s) => s.to('mock:out'),
    );
  await ctx.start();
  for (const [key, value] of [
    ['a', 1],
    ['b', 2],
    ['a', 3],
  ])
    await ctx.sendBody('direct:batch', value, { key });
  await output.waitForCount(2);
  assert.deepEqual(output.bodies, [[1, 3], [2]]);
  assert.deepEqual(
    output.received.map((x) => x.properties.CamelAggregatedCompletedBy),
    ['size', 'timeout'],
  );
  await ctx.sendBody('direct:batch', 4, { key: 'a' });
  await ctx.stop();
  assert.deepEqual(output.bodies, [[1, 3], [2], [4]]);
  assert.equal(output.received[2].properties.CamelAggregatedCompletedBy, 'force');
});

test('idempotent reservations are atomic, roll back across direct and evict only confirmed keys', async (t) => {
  const ctx = context(t);
  const repo = new MemoryIdempotentRepository(2);
  let fail = true;
  ctx
    .from('direct:in')
    .to('direct:reserve')
    .process(() => {
      if (fail) {
        fail = false;
        throw new Error('downstream');
      }
    })
    .delay(5)
    .to('mock:unique');
  ctx.from('direct:reserve').idempotentConsumer(header('id'), { repository: repo });
  await ctx.start();
  await assert.rejects(ctx.sendBody('direct:in', 'failed', { id: '1' }), /downstream/);
  assert.equal(repo.size, 0);
  const replies = await Promise.all(
    Array.from({ length: 50 }, (_, i) => ctx.request('direct:in', i, { id: '1' })),
  );
  assert.equal(replies.filter((ex) => ex.properties.CamelDuplicateMessage).length, 49);
  for (const id of ['2', '3', '1']) await ctx.sendBody('direct:in', id, { id });
  assert.equal(repo.size, 2);
  assert.deepEqual(ctx.getMockEndpoint('mock:unique').bodies, [0, '2', '3', '1']);
  await assert.rejects(ctx.sendBody('direct:in', 'x'), /idempotency key/);
});

test('redelivery restores the failed step input, dead letters the original, and records metrics', async (t) => {
  const ctx = context(t);
  const attempts = [],
    done = [];
  ctx
    .from('direct:start')
    .routeId('retry')
    .errorHandler(
      deadLetterChannel('mock:dead', {
        maximumRedeliveries: 2,
        redeliveryDelay: 1,
        backOffMultiplier: 2,
        useOriginalMessage: true,
        onRedelivery: (ex) => {
          ex.headers.retry = true;
        },
      }),
    )
    .onCompletion((ex) => {
      done.push(ex.exception);
    })
    .to('mock:before')
    .setBody('prepared')
    .process((ex) => {
      attempts.push([ex.body, ex.headers.CamelRedeliveryCounter, ex.headers.retry]);
      ex.body = 'dirty';
      throw new Error('temporary');
    })
    .to('mock:after');
  await ctx.start();
  const result = await ctx.request('direct:start', 'original', { a: 1 });
  assert.equal(result.properties.CamelExceptionCaught.message, 'temporary');
  assert.equal(result.exception, undefined);
  assert.deepEqual(attempts, [
    ['prepared', undefined, undefined],
    ['prepared', 1, true],
    ['prepared', 2, true],
  ]);
  assert.deepEqual(done, [undefined]);
  assert.deepEqual(ctx.getMockEndpoint('mock:dead').bodies, ['original']);
  assert.deepEqual(ctx.getMockEndpoint('mock:before').bodies, ['original']);
  assert.deepEqual(ctx.getMockEndpoint('mock:after').bodies, []);
  assert.deepEqual(ctx.routes[0].stats, {
    received: 1,
    inFlight: 0,
    completed: 1,
    failed: 0,
    handled: 1,
    redelivered: 2,
  });
});

test('select exception policy and continue or propagate original cause', async (t) => {
  const ctx = context(t);
  const error = new RangeError('value');
  ctx
    .from('direct:errors')
    .onException((e) => e instanceof ValidationError, {
      continued: true,
      onException: (_e, ex) => {
        ex.body = 'fixed';
      },
    })
    .validate((ex) => ex.body !== null)
    .process((ex) => {
      if (ex.body === 0) throw error;
    })
    .to('mock:done');
  await ctx.start();
  assert.equal(await ctx.requestBody('direct:errors', null), 'fixed');
  await assert.rejects(ctx.requestBody('direct:errors', 0), (e) => e === error);
  assert.deepEqual(ctx.getMockEndpoint('mock:done').bodies, ['fixed']);
  assert.equal(ctx.routes[0].stats.failed, 1);
});

test('JSON, bytes, primitives, user-defined data formats and beans', async (t) => {
  const ctx = context(t).bind('twice', (v) => 2 * v);
  const format = { marshal: (v) => v.join('|'), unmarshal: (v) => v.split('|'), contentType: 'text/custom' };
  ctx
    .from('direct:json')
    .unmarshal('json')
    .transform((x) => x.number)
    .convertBodyTo('number')
    .to('bean:twice')
    .marshal('json')
    .convertBodyTo('buffer');
  ctx.from('direct:custom').marshal(format).unmarshal(format);
  ctx.from('direct:bool').convertBodyTo('boolean');
  await ctx.start();
  const ex = await ctx.request('direct:json', Buffer.from('{"number":"21"}'));
  assert.deepEqual(ex.body, Buffer.from('42'));
  assert.equal(ex.headers['content-type'], 'application/json');
  assert.deepEqual(await ctx.requestBody('direct:custom', ['a', 'b']), ['a', 'b']);
  assert.equal(await ctx.requestBody('direct:bool', 'FALSE'), false);
  await assert.rejects(ctx.requestBody('direct:bool', 'maybe'), /Cannot convert/);
  await assert.rejects(ctx.requestBody('direct:json', '{'), SyntaxError);
});

test('redelivery of a nested direct endpoint releases only reservations made inside that attempt', async (t) => {
  const ctx = context(t);
  const repo = new MemoryIdempotentRepository();
  let calls = 0;
  ctx
    .from('direct:outer')
    .errorHandler({ maximumRedeliveries: 1 })
    .idempotentConsumer(constant('outer'), { repository: repo })
    .to('direct:inner')
    .to('mock:success');
  ctx
    .from('direct:inner')
    .idempotentConsumer(constant('inner'), { repository: repo })
    .process(() => {
      if (++calls === 1) throw new Error('transient');
    });
  await ctx.start();
  await ctx.sendBody('direct:outer', 1);
  await ctx.sendBody('direct:outer', 2);
  assert.equal(calls, 2);
  assert.equal(repo.size, 2);
  assert.deepEqual(ctx.getMockEndpoint('mock:success').bodies, [1]);
});

test('a failing global dead letter route terminates once for direct and queued deliveries', async (t) => {
  for (const scheme of ['direct', 'seda']) {
    const errors = [];
    const target = scheme + ':dead';
    const ctx = context(t, {
      errorHandler: deadLetterChannel(target),
      onError: (e) => errors.push(e.message),
    });
    ctx.from('direct:in').throwException(new Error('original'));
    ctx.from(target).throwException(new Error('storage down'));
    await ctx.start();
    if (scheme === 'direct') await assert.rejects(ctx.sendBody('direct:in', 1), /storage down/);
    else {
      await ctx.sendBody('direct:in', 1);
      await ctx.awaitIdle();
      assert.deepEqual(errors, ['storage down']);
    }
    assert.equal(ctx.routes[1].stats.received, 1);
    await ctx.stop();
  }
});

test('log steps and endpoints send formatted data to the supplied logger', async (t) => {
  const logs = [];
  const ctx = context(t, { logger: (msg) => logs.push(msg) });
  ctx.from('direct:log').log('${header.id}: ${body}').to('log:events?showHeaders=true');
  await ctx.start();
  await ctx.sendBody('direct:log', 'hi', { id: 8 });
  assert.deepEqual(logs, ['8: hi', '[events] hi {"id":8}']);
});
