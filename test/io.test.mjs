import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readFile, writeFile, readdir, mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { CamelContext, HttpOperationFailedError, simple } from 'camel-typescript';

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'camel-io-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('file route reads stable inputs, preserves binary payloads, commits after delivery and archives failures', async (t) => {
  const root = await directory(t);
  const incoming = join(root, 'in');
  const out = join(root, 'out');
  await mkdir(incoming);
  const data = Buffer.from([0, 1, 2, 254, 255]);
  await writeFile(join(incoming, 'a.bin'), data);
  await writeFile(join(incoming, 'b.bin'), 'bad');
  await writeFile(join(incoming, 'ignored.txt'), 'other');
  const failure = Promise.withResolvers();
  const c = new CamelContext({
    onError: (error, ex) => failure.resolve([error.message, ex.headers.CamelFileName]),
  });
  c.from(`file:${incoming}?initialDelay=0&delay=5&readLock=changed&include=.*\.bin$&moveFailed=errors`)
    .validate((ex) => ex.headers.CamelFileLength === 5, 'bad length')
    .to(`file:${out}?fileName=${'\${file:name.noext}'}.done`)
    .to('mock:done');
  await c.start();
  try {
    await c.getMockEndpoint('mock:done').waitForCount(1);
    assert.deepEqual(await failure.promise, ['bad length', 'b.bin']);
  } finally {
    await c.stop();
  }
  assert.deepEqual(await readFile(join(out, 'a.done')), data);
  assert.deepEqual(await readFile(join(incoming, '.camel', 'a.bin')), data);
  assert.equal(await readFile(join(incoming, 'errors', 'b.bin'), 'utf8'), 'bad');
  assert.equal(await readFile(join(incoming, 'ignored.txt'), 'utf8'), 'other');
  assert.equal(c.getMockEndpoint('mock:done').received[0].headers.CamelFileNameProduced, join(out, 'a.done'));
});

test('noop remembers delivered versions and picks up changes; delete commits successful messages', async (t) => {
  const root = await directory(t);
  const c = new CamelContext();
  c.from(`file:${root}?initialDelay=0&delay=5&noop=true&fileName=a.txt&charset=utf8`).to('mock:versions');
  await writeFile(join(root, 'a.txt'), 'first');
  await c.start();
  const versions = c.getMockEndpoint('mock:versions');
  try {
    await versions.waitForCount(1);
    await sleep(25);
    assert.deepEqual(versions.bodies, ['first']);
    await writeFile(join(root, 'a.txt'), 'second');
    await versions.waitForCount(2);
    assert.deepEqual(versions.bodies, ['first', 'second']);
  } finally {
    await c.stop();
  }
  const second = new CamelContext();
  second.from(`file:${root}?initialDelay=0&delay=5&delete=true`).to('mock:delete');
  await second.start();
  try {
    await second.getMockEndpoint('mock:delete').waitForCount(1);
  } finally {
    await second.stop();
  }
  assert.deepEqual(await readdir(root), []);
});

test('file producer append, ignore, fail, override, header names and name validation', async (t) => {
  const root = await directory(t);
  const c = new CamelContext();
  t.after(() => c.stop());
  await c.start();
  const uri = `file:${root}?fileName=events.txt`;
  const path = join(root, 'events.txt');
  await c.sendBody(uri, 'first');
  await c.sendBody(uri + '&fileExist=Ignore', 'second');
  await assert.rejects(c.sendBody(uri + '&fileExist=Fail', 'third'), { code: 'EEXIST' });
  await c.sendBody(uri + '&fileExist=Append&appendChars=%0A', ' fourth');
  assert.equal(await readFile(path, 'utf8'), 'first fourth\n');
  await c.sendBody(`file:${root}`, 'final', { CamelFileName: 'events.txt' });
  assert.equal(await readFile(path, 'utf8'), 'final');
  await assert.rejects(c.sendBody(`file:${root}`, 'x', { CamelFileName: '../other' }), /single file name/);
  assert.deepEqual(await readdir(root), ['events.txt']);
});

test('platform HTTP matches path variables and query, chooses static paths, enforces verbs, sends JSON', async (t) => {
  const errors = [];
  const c = new CamelContext({ http: { maxRequestBytes: 50 }, onError: (e) => errors.push(e.message) });
  t.after(() => c.stop());
  c.from('platform-http:/items/{id}?httpMethodRestrict=POST')
    .unmarshal('json')
    .setBody((ex) => ({ id: ex.headers.id, source: ex.headers.channel, value: ex.body.value + 1 }))
    .setHeader('CamelHttpResponseCode', 201)
    .setHeader('X-Receipt', simple('created-${header.id}'))
    .marshal('json');
  c.from('platform-http:/items/special?httpMethodRestrict=POST').setBody('specific');
  c.from('platform-http:/items/{id}?httpMethodRestrict=GET').setBody(simple('get-${header.id}'));
  c.from('platform-http:/fail').throwException(new Error('internal failure'));
  await c.start();
  const request = (path, init) => fetch(c.httpUrl + path, init);
  const result = await request('/items/caf%C3%A9?channel=web', {
    method: 'POST',
    body: '{"value":9}',
    headers: { 'X-Client': 'test', 'Content-Type': 'application/json' },
  });
  assert.equal(result.status, 201);
  assert.equal(result.headers.get('x-receipt'), 'created-café');
  assert.equal(result.headers.get('x-client'), null);
  assert.match(result.headers.get('content-type'), /application\/json/);
  assert.deepEqual(await result.json(), { id: 'café', source: 'web', value: 10 });
  assert.equal(await (await request('/items/special', { method: 'POST' })).text(), 'specific');
  assert.equal(await (await request('/items/one')).text(), 'get-one');
  assert.equal((await request('/items/one', { method: 'DELETE' })).status, 405);
  assert.equal((await request('/unknown')).status, 404);
  assert.equal((await request('/items/x', { method: 'POST', body: 'x'.repeat(51) })).status, 413);
  const failure = await request('/fail');
  assert.equal(failure.status, 500);
  assert.equal(await failure.text(), 'Internal server error');
  assert.deepEqual(errors, ['internal failure']);
});

test('HTTP producer uses method, JSON, query and headers, supports error responses and response limits', async (t) => {
  const server = new CamelContext();
  server
    .from('platform-http:/echo?httpMethodRestrict=PUT')
    .unmarshal('json')
    .setBody((ex) => [ex.headers.q, ex.headers['x-id'], ex.body])
    .setHeader('X-Result', 'yes')
    .marshal('json');
  server.from('platform-http:/missing').setHeader('CamelHttpResponseCode', 404).setBody('missing');
  server.from('platform-http:/bytes').setBody(Buffer.alloc(512, 1));
  await server.start();
  t.after(() => server.stop());
  const c = new CamelContext({ http: { maxResponseBytes: 128 } });
  t.after(() => c.stop());
  c.from('direct:call')
    .setHeader('X-Id', '7')
    .to(server.httpUrl + '/echo?httpMethod=PUT&q=hello%20world')
    .unmarshal('json');
  await c.start();
  const ex = await c.request('direct:call', { ok: true });
  assert.deepEqual(ex.body, ['hello world', '7', { ok: true }]);
  assert.equal(ex.headers.CamelHttpResponseCode, 200);
  assert.equal(ex.headers['X-Result'], 'yes');
  await assert.rejects(
    c.request(server.httpUrl + '/missing', null),
    (err) =>
      err instanceof HttpOperationFailedError &&
      err.statusCode === 404 &&
      err.responseBody.toString() === 'missing',
  );
  const found = await c.request(server.httpUrl + '/missing?throwExceptionOnFailure=false', null);
  assert.equal(found.headers.CamelHttpResponseCode, 404);
  assert.equal(found.body.toString(), 'missing');
  await assert.rejects(c.request(server.httpUrl + '/bytes', null), /exceeds 128/);
});

test('HTTP start failure releases earlier resources and supports retry', async (t) => {
  const first = new CamelContext();
  first.from('platform-http:/').setBody('one');
  await first.start();
  t.after(() => first.stop());
  const port = Number(new URL(first.httpUrl).port);
  const second = new CamelContext({ http: { port } });
  t.after(() => second.stop());
  second.from('platform-http:/').setBody('two');
  await assert.rejects(second.start(), { code: 'EADDRINUSE' });
  assert.equal(second.status, 'stopped');
  await first.stop();
  await second.start();
  assert.equal(await (await fetch(second.httpUrl)).text(), 'two');
});

test('a replacement arriving during processing is delivered separately and existing archives survive', async (t) => {
  const root = await directory(t);
  await mkdir(join(root, '.camel'));
  await writeFile(join(root, '.camel', 'input.txt'), 'prior');
  const input = join(root, 'input.txt');
  await writeFile(input, 'first');
  const c = new CamelContext();
  c.from(`file:${root}?initialDelay=0&delay=5ms&charset=utf8`)
    .process(async (ex) => {
      if (ex.body === 'first') await writeFile(input, 'replacement');
    })
    .to('mock:versions');
  await c.start();
  const mock = c.getMockEndpoint('mock:versions');
  try {
    await mock.waitForCount(2);
  } finally {
    await c.stop();
  }
  assert.deepEqual(mock.bodies, ['first', 'replacement']);
  const archives = await readdir(join(root, '.camel'));
  assert.equal(archives.length, 2);
  const data = await Promise.all(archives.map((file) => readFile(join(root, '.camel', file), 'utf8')));
  assert.deepEqual(data.sort(), ['prior', 'replacement']);
});
