import test from 'node:test';
import assert from 'node:assert/strict';
import { CamelContext, body, collectBodies } from 'camel-typescript';

test('streaming a long async generator retains at most one lookahead beyond the worker limit', async (t) => {
  const ctx = new CamelContext();
  t.after(() => ctx.stop());
  let produced = 0,
    done = 0,
    peak = 0,
    sum = 0;
  const total = 10_000;
  async function* source() {
    for (let i = 0; i < total; i++) {
      produced++;
      peak = Math.max(peak, produced - done);
      yield i;
    }
  }
  ctx.from('direct:stream').split(
    body(),
    (s) =>
      s.process(async (ex) => {
        assert.equal(ex.properties.CamelSplitIndex, ex.body);
        const last = ex.body === total - 1;
        assert.equal(ex.properties.CamelSplitComplete, last);
        assert.equal(ex.properties.CamelSplitSize, last ? total : undefined);
        if (ex.body % 29 === 0) await new Promise((resolve) => setImmediate(resolve));
        sum += ex.body;
        done++;
      }),
    { concurrency: 4, stopOnException: true },
  );
  await ctx.start();
  await ctx.sendBody('direct:stream', source());
  assert.ok(peak <= 5, `Observed ${peak} buffered items`);
  assert.equal(done, total);
  assert.equal(sum, (total * (total - 1)) / 2);
});

test('streaming stops pulling and closes an unbounded source on failure', async (t) => {
  let pulled = 0,
    closed = false;
  function* source() {
    try {
      while (true) yield ++pulled;
    } finally {
      closed = true;
    }
  }
  const ctx = new CamelContext();
  t.after(() => ctx.stop());
  ctx.from('direct:stop').split(body(), (s) => s.validate((ex) => ex.body < 3, 'limit reached'), {
    streaming: true,
    stopOnException: true,
  });
  await ctx.start();
  await assert.rejects(ctx.sendBody('direct:stop', source()), /limit reached/);
  assert.equal(closed, true);
  assert.equal(pulled, 4);
});

test('streaming aggregation follows completion order while keeping one active merge', async (t) => {
  const ctx = new CamelContext();
  t.after(() => ctx.stop());
  const release = Promise.withResolvers();
  const merging = Promise.withResolvers();
  let active = 0;
  ctx.from('direct:parts').split(
    body(),
    (s) =>
      s.process(async (ex) => {
        if (ex.body === 1) await release.promise;
      }),
    {
      streaming: true,
      concurrency: 2,
      aggregationStrategy: async (previous, next) => {
        assert.equal(++active, 1);
        merging.resolve();
        await new Promise((resolve) => setImmediate(resolve));
        active--;
        return collectBodies(previous, next);
      },
    },
  );
  await ctx.start();
  const reply = ctx.requestBody('direct:parts', [1, 2]);
  await merging.promise;
  release.resolve();
  assert.deepEqual(await reply, [2, 1]);
});

test('cancelling a parallel split joins all running children before rejecting', async (t) => {
  for (const streaming of [false, true]) {
    const ctx = new CamelContext();
    t.after(() => ctx.stop());
    const controller = new AbortController();
    const release = Promise.withResolvers(),
      ready = Promise.withResolvers();
    const finished = [];
    ctx.from('direct:cancel').split(
      body(),
      (s) =>
        s.process(async (ex) => {
          if (ex.body === 2) ready.resolve();
          await release.promise;
          finished.push(ex.body);
        }),
      { streaming, concurrency: 2 },
    );
    await ctx.start();
    const result = ctx.requestBody('direct:cancel', [1, 2, 3, 4], {}, controller.signal);
    await ready.promise;
    controller.abort();
    release.resolve();
    await assert.rejects(result, { name: 'AbortError' });
    assert.deepEqual(finished.sort(), [1, 2]);
    await ctx.stop();
  }
});

test('cancelling an idle split closes the source and drains active workers', { timeout: 3000 }, async (t) => {
  const ctx = new CamelContext();
  t.after(() => ctx.stop());
  const stop = new AbortController();
  const idle = Promise.withResolvers();
  const delivered = [];
  const release = Promise.withResolvers();
  const closed = Promise.withResolvers();
  const pending = Promise.withResolvers();
  let reads = 0,
    closes = 0;
  const rows = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      if (++reads <= 2) return { done: false, value: reads };
      idle.resolve();
      return pending.promise;
    },
    async return() {
      closes++;
      closed.resolve();
      return { done: true };
    },
  };
  ctx.from('direct:input').split(
    body(),
    (s) =>
      s.process(async (ex) => {
        await release.promise;
        delivered.push(ex.body);
      }),
    { concurrency: 2 },
  );
  await ctx.start();
  const reason = Error('stop split');
  const result = ctx.sendBody('direct:input', rows, {}, stop.signal);
  await idle.promise;
  stop.abort(reason);
  await closed.promise;
  assert.deepEqual(delivered, []);
  release.resolve();
  await assert.rejects(result, (e) => e === reason);
  assert.deepEqual(delivered, [1]);
  assert.equal(closes, 1);
  pending.reject(new Error('late read'));
  await ctx.awaitIdle();
});

test(
  'a worker failure stops an idle source, even when return is queued behind next',
  { timeout: 3000 },
  async (t) => {
    const ctx = new CamelContext();
    t.after(() => ctx.stop());
    const idle = Promise.withResolvers();
    const release = Promise.withResolvers();
    const closed = Promise.withResolvers();
    const seen = [];
    async function* source() {
      try {
        yield 1;
        yield 2;
        idle.resolve();
        await release.promise;
        yield 3;
      } finally {
        closed.resolve();
      }
    }
    ctx.from('direct:input').split(
      body(),
      (s) =>
        s.process(async (ex) => {
          seen.push(ex.body);
          await idle.promise;
          throw Error('route failed');
        }),
      { concurrency: 2, stopOnException: true },
    );
    await ctx.start();
    try {
      await assert.rejects(ctx.sendBody('direct:input', source()), /route failed/);
    } finally {
      release.resolve();
    }
    await closed.promise;
    assert.deepEqual(seen, [1]);
  },
);

test(
  'lookahead false streams live records on arrival with backpressure and a fresh index',
  { timeout: 3000 },
  async (t) => {
    const ctx = new CamelContext();
    t.after(() => ctx.stop());
    let processed = 0;
    const seen = [];
    async function* source() {
      for (let i = 0; i < 5; i++) {
        assert.equal(processed, i, 'the previous worker finishes before the next pull');
        yield i;
      }
    }
    ctx
      .from('direct:live')
      .setProperty('CamelSplitComplete', true)
      .setProperty('CamelSplitSize', 12)
      .split(
        body(),
        (route) =>
          route.process(async (ex) => {
            assert.equal(ex.properties.CamelSplitIndex, ex.body);
            assert.equal(Object.hasOwn(ex.properties, 'CamelSplitComplete'), false);
            assert.equal(Object.hasOwn(ex.properties, 'CamelSplitSize'), false);
            seen.push(ex.body);
            await new Promise((resolve) => setImmediate(resolve));
            processed++;
          }),
        { lookahead: false, stopOnException: true },
      );
    await ctx.start();
    await ctx.sendBody('direct:live', source());
    assert.deepEqual(seen, [0, 1, 2, 3, 4]);
  },
);

test('synchronous streams unwrap promise values and release a pending one on abort', async (t) => {
  const ctx = new CamelContext();
  t.after(() => ctx.stop());
  const results = [];
  ctx.from('direct:promises').split(
    body(),
    (s) =>
      s.process((ex) => {
        results.push(ex.body);
      }),
    { lookahead: false },
  );
  await ctx.start();
  const idle = Promise.withResolvers();
  const controller = new AbortController();
  let closed = false;
  function* source() {
    try {
      yield Promise.resolve(42);
      idle.resolve();
      yield new Promise(() => {});
    } finally {
      closed = true;
    }
  }
  const sent = ctx.sendBody('direct:promises', source(), {}, controller.signal);
  await idle.promise;
  controller.abort();
  await assert.rejects(sent, { name: 'AbortError' });
  assert.ok(closed);
  assert.deepEqual(results, [42]);
});
