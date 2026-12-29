import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, copyFileSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const cwd = mkdtempSync(join(tmpdir(), 'camel-consumer-'));
const run = (binary, ...args) => execFileSync(binary, args, { cwd, encoding: 'utf8', timeout: 120_000 });
try {
  const [archive] = JSON.parse(
    execFileSync('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', cwd], {
      encoding: 'utf8',
    }),
  );
  const files = archive.files.map((f) => f.path);
  for (const path of [
    'dist/index.js',
    'dist/index.d.ts',
    'dist/cli.js',
    'dist/yaml.js',
    'dist/yaml.d.ts',
    'dist/schema-registry.js',
    'dist/schema-registry.d.ts',
    'examples/orders.ts',
    'examples/greeting.yaml',
    'LICENSE',
    'NOTICE',
    'README.md',
    'FEATURES.md',
    'GUIDE.md',
  ]) {
    assert.ok(files.includes(path), 'Missing ' + path);
  }
  assert.ok(
    files.every((path) =>
      /^(?:dist\/|examples\/|package\.json$|README\.md$|FEATURES\.md$|GUIDE\.md$|LICENSE$|NOTICE$)/.test(
        path,
      ),
    ),
  );
  writeFileSync(join(cwd, 'package.json'), JSON.stringify({ type: 'module', private: true }));
  run(
    'npm',
    'install',
    '--ignore-scripts',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    './' + archive.filename,
    '@types/node@>=22.15',
  );
  const library = join(cwd, 'node_modules', 'camel-typescript');
  run(process.execPath, '--input-type=module', '-e', "import 'camel-typescript/schema-registry'");
  copyFileSync('test/public-api.ts', join(cwd, 'contracts.ts'));
  copyFileSync(join(library, 'examples/orders.ts'), join(cwd, 'orders.ts'));
  copyFileSync(join(library, 'examples/greeting.yaml'), join(cwd, 'example.yaml'));
  writeFileSync(
    join(cwd, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        exactOptionalPropertyTypes: true,
        noEmit: true,
        target: 'ES2023',
        module: 'NodeNext',
        types: ['node'],
        lib: ['ES2023'],
      },
    }),
  );
  const snippets = ['README.md', 'FEATURES.md'].flatMap((path) =>
    Array.from(
      readFileSync(join(library, path), 'utf8').matchAll(/```ts\n([\s\S]+?)```/g),
      (match) => match[1],
    ),
  );
  assert.ok(snippets.length >= 3);
  for (const [i, code] of snippets.entries()) writeFileSync(join(cwd, 'snippet' + i + '.ts'), code);
  run(resolve('node_modules/.bin/tsc'), '-p', 'tsconfig.json');
  const output = run(process.execPath, '--experimental-strip-types', 'orders.ts');
  assert.match(output, /total: 5500/);
  const results = snippets.map((_, i) =>
    run(process.execPath, '--experimental-strip-types', 'snippet' + i + '.ts'),
  );
  assert.match(results[0], /Hello, Ada!/);
  assert.match(results[1], /completed: 1/);
  assert.match(results[2], /500500/);
  const cli = join(cwd, 'node_modules', '.bin', 'camel-ts');
  assert.match(run(cli, 'validate', 'example.yaml'), /direct:greet/);
  assert.equal(run(cli, 'request', 'example.yaml', 'direct:greet', 'Ada').trim(), 'Hello, Ada!');
  console.log(
    `${archive.filename}: ${files.length} files, ${archive.size} bytes. Type contracts, examples and CLI passed.`,
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
