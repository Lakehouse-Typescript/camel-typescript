import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { loadYaml } from 'camel-typescript/yaml';

test('load route and from forms across YAML documents, placeholders, tokenizing, filtering and parameters', async (t) => {
  const ctx = loadYaml(
    `
- route:
    id: input
    from:
      uri: 'direct:{{source}}'
      steps:
        - setHeader:
            name: channel
            expression:
              constant: chosen
        - split:
            tokenize:
              token: ','
              skipEmpty: true
            steps:
              - filter:
                  expression:
                    simple:
                      expression: "\${body} != 'skip'"
                  steps:
                    - to:
                        uri: seda:jobs
                        parameters:
                          waitForTaskToComplete: Always
        - toD: 'mock:\${header.channel}'
---
from:
  uri: seda:jobs
  parameters:
    concurrentConsumers: 2
  steps:
    - transform:
        simple: "part/\${body}"
    - to:
        uri: mock:parts
`,
    { properties: { source: 'sample' } },
  );
  t.after(() => ctx.stop());
  ctx.validate();
  assert.equal(ctx.routes[0].id, 'input');
  await ctx.start();
  await ctx.sendBody('direct:sample', 'a,,skip,b');
  assert.deepEqual(ctx.getMockEndpoint('mock:parts').bodies, ['part/a', 'part/b']);
  assert.deepEqual(ctx.getMockEndpoint('mock:chosen').bodies, ['a,,skip,b']);
});

test('YAML data formats, simple expressions, multicast, direct and recipient list', async (t) => {
  const ctx = loadYaml(`
- from:
    uri: direct:test
    steps:
      - unmarshal:
          json: {}
      - setProperty:
          name: before
          simple: "\${body.amount}"
      - setBody:
          exchangeProperty: before
      - convertBodyTo:
          type: java.lang.String
      - loop:
          constant: 2
          steps:
            - setBody:
                simple: 'x\${body}'
      - multicast:
          steps:
            - to: mock:one
            - to: mock:two
      - recipientList:
          header: more
      - removeHeader: more
      - marshal:
          json: {}
`);
  t.after(() => ctx.stop());
  await ctx.start();
  const result = await ctx.request('direct:test', '{"amount":8}', { more: 'mock:three,mock:four' });
  assert.equal(result.body, '"xx8"');
  assert.equal(result.headers.more, undefined);
  for (const sink of ['one', 'two', 'three', 'four'])
    assert.deepEqual(ctx.getMockEndpoint('mock:' + sink).bodies, ['xx8']);
});

test('invalid YAML is rejected with route or step context', () => {
  for (const [source, match] of [
    ['[]', /at least one/],
    ['- invalid: {}', /Route 1/],
    ['- from: {uri: "direct:one", typo: true}', /typo/],
    ['- from: {uri: "direct:one", steps: [{badStep: {}}]}', /Route 1.*Step 1.*badStep/],
    ['- from: {uri: "direct:one", steps: [{setBody: {bad: 1}}]}', /Unknown field/],
    ['- from: {uri: "direct:one", steps: [{filter: {simple: "wrong", steps: []}}]}', /predicate/],
    ['- from: {uri: "direct:x", uri: "direct:y"}', /unique/],
    ['- from: {uri: "direct:x", steps: [{to: "mock:y", stop: {}}]}', /one operation/],
  ])
    assert.throws(() => loadYaml(source), match);
});

test('packaged YAML examples run and CLI emits request results separately from diagnostics', async (t) => {
  const run = (...args) =>
    promisify(execFile)(process.execPath, ['dist/cli.js', ...args], { timeout: 30000 });
  const greeting = 'examples/greeting.yaml';
  assert.match((await run('validate', greeting)).stdout, /greet.*direct:greet/);
  assert.equal(
    (await run('request', greeting, 'direct:greet', 'Ada', '--header', 'language=es')).stdout.trim(),
    'Hola, Ada!',
  );
  assert.equal(
    (await run('request', greeting, 'direct:greet', '"Lin"', '--json')).stdout.trim(),
    'Hello, Lin!',
  );
  assert.match((await run('run', 'examples/http.yaml', '--duration', '20')).stderr, /127\.0\.0\.1:/);
  await assert.rejects(run('request', greeting, 'direct:greet', 'Ada', '--header', 'bad'), /NAME=VALUE/);
  await assert.rejects(run('request', greeting, 'direct:missing', 'Ada'), /No consumer/);
  const ctx = loadYaml(await readFile('examples/http.yaml', 'utf8'));
  t.after(() => ctx.stop());
  await ctx.start();
  assert.equal(await (await fetch(ctx.httpUrl + '/hello/Sam')).text(), 'Hello, Sam!');
});

test('endpoint parameters resolve properties before query encoding, including inside a nested route', async (t) => {
  const ctx = loadYaml(
    `
- from:
    uri: direct:in
    steps:
      - choice:
          when:
            - header: enabled
              steps:
                - to:
                    uri: seda:jobs
                    parameters:
                      size: '{{capacity}}'
                      waitForTaskToComplete: '{{wait:Always}}'
- from:
    uri: seda:jobs
    parameters:
      size: '{{capacity}}'
      concurrentConsumers: '{{workers:1}}'
    steps:
      - to: mock:jobs
`,
    { properties: { capacity: 3 } },
  );
  t.after(() => ctx.stop());
  ctx.validate();
  await ctx.start();
  await ctx.sendBody('direct:in', 1, { enabled: 'false' });
  await ctx.sendBody('direct:in', 2, { enabled: 'true' });
  assert.deepEqual(ctx.getMockEndpoint('mock:jobs').bodies, [2]);
  assert.throws(
    () => loadYaml('from: {uri: "seda:x", parameters: {size: "{{missing}}"}}'),
    /Missing property/,
  );
});

test('YAML wire tap, duplicate handling, validation, cleanup, logging and stop', async (t) => {
  const logs = [];
  const ctx = loadYaml(
    `
- from:
    uri: direct:in
    steps:
      - validate:
          simple: "\${body} != null"
      - idempotentConsumer:
          header: id
      - wireTap: mock:audit
      - removeHeaders:
          pattern: "X-*"
      - log:
          message: "processing \${body}"
      - stop: {}
      - to: mock:never
`,
    { logger: (message) => logs.push(message) },
  );
  t.after(() => ctx.stop());
  await ctx.start();
  await ctx.sendBody('direct:in', 'first', { id: '42', 'x-a': 7 });
  await ctx.sendBody('direct:in', 'duplicate', { id: '42' });
  await ctx.awaitIdle();
  assert.deepEqual(logs, ['processing first']);
  assert.deepEqual(ctx.getMockEndpoint('mock:audit').bodies, ['first']);
  assert.equal(ctx.getMockEndpoint('mock:never').receivedCounter, 0);
});

test('YAML supports immediate split delivery with index metadata', async (t) => {
  const ctx = loadYaml(`
- from:
    uri: direct:live
    steps:
      - split:
          tokenize:
            token: ','
          lookahead: false
          steps:
            - to: mock:items
`);
  t.after(() => ctx.stop());
  await ctx.start();
  await ctx.sendBody('direct:live', 'east,west');
  const mock = ctx.getMockEndpoint('mock:items');
  assert.deepEqual(mock.bodies, ['east', 'west']);
  assert.deepEqual(
    mock.received.map(({ properties: p }) => [p.CamelSplitIndex, p.CamelSplitComplete, p.CamelSplitSize]),
    [
      [0, undefined, undefined],
      [1, undefined, undefined],
    ],
  );
});
