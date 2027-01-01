#!/usr/bin/env node
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { loadYaml } from './yaml.js';
import { asError, CamelError, textBody } from './exchange.js';
import { checkNumber } from './uri.js';

const usage = `Usage:
  camel-ts validate routes.yaml
  camel-ts request routes.yaml URI BODY [--json] [--header NAME=VALUE]
  camel-ts run routes.yaml [--host HOST] [--port PORT] [--duration MS]

Use --property NAME=VALUE to supply a route property. Repeat for multiple values.

  -h, --help  Show this help
  --version   Print the installed version

Example:
  camel-ts request routes.yaml direct:start hello --json`;

function assignments(items: string[] = []): Record<string, string> {
  return Object.fromEntries(
    items.map((item) => {
      const i = item.indexOf('=');
      if (i < 1) throw new CamelError(`Expected NAME=VALUE, received "${item}"`);
      return [item.slice(0, i), item.slice(i + 1)];
    }),
  );
}

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      json: { type: 'boolean' },
      header: { type: 'string', multiple: true },
      property: { type: 'string', multiple: true },
      host: { type: 'string' },
      port: { type: 'string' },
      duration: { type: 'string' },
    },
  });
  if (values.help) {
    console.log(usage);
    return;
  }
  const [command, path, uri, input] = positionals;
  if (
    !command ||
    !path ||
    !['validate', 'request', 'run'].includes(command) ||
    positionals.length !== (command === 'request' ? 4 : 2)
  ) {
    throw new CamelError(usage);
  }
  if (command !== 'request' && (values.header || values.json))
    throw new CamelError('Use --header and --json with request');
  if (command !== 'run' && values.duration !== undefined) throw new CamelError('Use --duration with run');
  const duration =
    values.duration === undefined ? undefined : checkNumber('duration', Number(values.duration), 1);
  const port = checkNumber('port', Number(values.port ?? 0), 0, 65535);
  const ctx = loadYaml(await readFile(path, 'utf8'), {
    properties: assignments(values.property),
    http: { host: values.host ?? '127.0.0.1', port },
    logger: (message) => console.error(message),
    onError: (error) => {
      console.error(error.message);
      process.exitCode = 1;
    },
  });
  if (command === 'validate') {
    ctx.validate();
    for (const route of ctx.routes) console.log(`${route.id}  ${route.from}  (${route.steps.length} steps)`);
    return;
  }
  await ctx.start();
  try {
    if (command === 'request') {
      const reply = await ctx.requestBody(
        uri!,
        values.json ? JSON.parse(input!) : input,
        assignments(values.header),
      );
      console.log(textBody(reply));
    } else {
      console.error(`Started ${ctx.routes.length} route(s)${ctx.httpUrl ? ' at ' + ctx.httpUrl : ''}`);
      await new Promise<void>((resolve) => {
        const finish = () => {
          clearTimeout(timer);
          process.off('SIGINT', finish);
          process.off('SIGTERM', finish);
          resolve();
        };
        const timer = duration ? setTimeout(finish, duration) : undefined;
        process.once('SIGINT', finish);
        process.once('SIGTERM', finish);
      });
    }
  } finally {
    await ctx.stop();
  }
}

main().catch((error) => {
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    error.message =
      error.message.split('. To specify a positional argument')[0] + '\nRun camel-ts --help for usage.';
  }
  console.error(asError(error).message);
  process.exitCode = 1;
});
