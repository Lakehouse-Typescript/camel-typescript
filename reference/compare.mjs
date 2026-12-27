import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { CamelContext, deadLetterChannel, header, simple, simplePredicate, tokenize } from 'camel-typescript';

const cwd = fileURLToPath(new URL('.', import.meta.url));
execFileSync(
  'mvn',
  [
    '-q',
    '-B',
    'org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath',
    '-Dmdep.outputFile=target/classpath.txt',
  ],
  { cwd, timeout: 180_000, stdio: 'inherit' },
);
const classpath = readFileSync(new URL('target/classpath.txt', import.meta.url), 'utf8').trim();
const output = execFileSync('java', ['-cp', classpath, 'Reference.java'], {
  cwd,
  encoding: 'utf8',
  timeout: 90_000,
});
const expected = output
  .split(/\r?\n/)
  .filter((line) => line.startsWith('TRACE '))
  .map((line) => line.slice(6));
const actual = [];
const trace = (...fields) => actual.push(fields.map((value) => String(value ?? null)).join('|'));
let attempts = 0;
const ctx = new CamelContext();
ctx
  .from('direct:orders')
  .setProperty('initial', (ex) => ex.body)
  .setHeader('Tier', header('priority'))
  .choice((c) =>
    c
      .when(simplePredicate("${header.tier} == 'high' && ${body} >= 0"), (r) =>
        r.setBody(simple('express-${body}')),
      )
      .when(simplePredicate('${body} < 0'), (r) => r.setBody('rejected'))
      .otherwise((r) => r.setBody(simple('regular-${body}'))),
  )
  .process((ex) => trace('order', ex.properties.initial, ex.body, ex.headers.tier));
ctx
  .from('direct:split')
  .split(tokenize(','), (r) =>
    r
      .process((ex) =>
        trace(
          'part',
          ex.body,
          ex.properties.CamelSplitIndex,
          ex.properties.CamelSplitSize,
          ex.properties.CamelSplitComplete,
        ),
      )
      .setBody('child'),
  )
  .process((ex) => trace('after', ex.body));
ctx.from('direct:left').setHeader('left', 1).setBody(simple('L-${body}'));
ctx
  .from('direct:right')
  .process((ex) => trace('right', ex.body, ex.headers.left))
  .setBody(simple('R-${body}'));
ctx
  .from('direct:both')
  .multicast(['direct:left', 'direct:right'])
  .process((ex) => trace('both', ex.body, ex.headers.left));
ctx
  .from('direct:loop')
  .loop(3, (r) =>
    r
      .process((ex) => trace('loop', ex.properties.CamelLoopIndex, ex.properties.CamelLoopSize, ex.body))
      .setBody(simple('${body}x')),
  )
  .process((ex) => trace('done', ex.body));
ctx
  .from('direct:retry')
  .errorHandler(deadLetterChannel('direct:dead', { useOriginalMessage: true, maximumRedeliveries: 2 }))
  .setBody(simple('prepared-${body}'))
  .process((ex) => {
    trace('attempt', ex.body, ex.headers.CamelRedeliveryCounter);
    ex.body = 'changed';
    if (++attempts !== 3) throw new Error('try again');
  })
  .process((ex) => trace('ok', ex.body, ex.headers.CamelRedeliveryCounter));
ctx.from('direct:dead').process((ex) => trace('dead', ex.body, ex.properties.CamelExceptionCaught.message));
ctx
  .from('direct:once')
  .idempotentConsumer(header('id'))
  .process((ex) => trace('once', ex.body));
ctx.from('direct:stream').split(
  (ex) => ex.body,
  (s) =>
    s.process((ex) =>
      trace(
        'stream',
        ex.body,
        ex.properties.CamelSplitIndex,
        ex.properties.CamelSplitSize,
        ex.properties.CamelSplitComplete,
      ),
    ),
  { streaming: true },
);
ctx.from('direct:slip').routingSlip(header('steps'));
ctx.from('direct:prefix').setBody(simple('p-${body}'));
ctx.from('direct:suffix').setBody(simple('${body}-s'));
ctx.from('direct:balance').loadBalance(['direct:prefix', 'direct:suffix']);
ctx.from('seda:reply').setBody(simple('queued-${body}'));
await ctx.start();
try {
  for (let i = -15; i <= 32; i++)
    await ctx.requestBody('direct:orders', i, { priority: i % 3 === 0 ? 'high' : 'low' });
  for (const value of ['one,two,three', 'solo', '東京,é,🍎,5']) await ctx.requestBody('direct:split', value);
  await ctx.requestBody('direct:both', 'seed');
  await ctx.requestBody('direct:loop', 's');
  await ctx.requestBody('direct:retry', 'first');
  await ctx.requestBody('direct:retry', 'second');
  for (let i = 0; i < 21; i++) await ctx.sendBody('direct:once', i, { id: i % 7 });
  await ctx.requestBody('direct:stream', ['1', '2', '3', '4']);
  trace(
    'slip',
    await ctx.requestBody('direct:slip', 'in', { steps: 'direct:suffix,direct:prefix,direct:suffix' }),
  );
  for (let i = 0; i < 12; i++) trace('roundRobin', await ctx.requestBody('direct:balance', i));
  trace('seda', await ctx.requestBody('seda:reply', 'hi'));
} finally {
  await ctx.stop();
}
assert.deepEqual(actual, expected);
console.log(`Matched all ${expected.length} Apache Camel trace events.`);
