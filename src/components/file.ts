import { randomUUID } from 'node:crypto';
import {
  copyFile,
  mkdir,
  open,
  readFile,
  readdir,
  rename,
  rm,
  stat,
  unlink,
  writeFile,
} from 'node:fs/promises';
import { constants } from 'node:fs';
import { join, resolve } from 'node:path';
import { asError, CamelError, Exchange, textBody } from '../exchange.js';
import { template } from '../expressions.js';
import type { EndpointUri } from '../uri.js';
import { schedule, type Consume, type Failure, type Stop } from './sources.js';

function filename(name: string): string {
  if (!name || name === '.' || name === '..' || /[/\\\0]/.test(name))
    throw new CamelError('Expected a single file name');
  return name;
}

export function fileProducer(uri: EndpointUri) {
  uri.check('fileName', 'fileExist', 'autoCreate', 'appendChars');
  const directory = resolve(uri.path);
  const pattern = uri.params.get('fileName');
  const read = pattern === null ? undefined : template(pattern);
  const mode = uri.oneOf('fileExist', ['Override', 'Append', 'Fail', 'Ignore'], 'Override');
  const autoCreate = uri.boolean('autoCreate', true);
  const append = uri.params.get('appendChars');
  return async (ex: Exchange) => {
    const name = filename(String(read ? (read(ex) ?? '') : (ex.headers.CamelFileName ?? ex.id)));
    if (autoCreate) await mkdir(directory, { recursive: true });
    const path = join(directory, name);
    const bytes = ex.body instanceof Uint8Array ? ex.body : Buffer.from(textBody(ex.body));
    const data = append ? Buffer.concat([bytes, Buffer.from(append)]) : bytes;
    if (mode === 'Override') {
      const temp = join(directory, `.${randomUUID()}.tmp`);
      try {
        await writeFile(temp, data, { flag: 'wx' });
        await rename(temp, path);
      } finally {
        await rm(temp, { force: true });
      }
    } else {
      const flags =
        constants.O_WRONLY |
        constants.O_CREAT |
        constants.O_NOFOLLOW |
        (mode === 'Append' ? constants.O_APPEND : constants.O_EXCL);
      try {
        const handle = await open(path, flags);
        try {
          await handle.writeFile(data);
        } finally {
          await handle.close();
        }
      } catch (error) {
        if (mode !== 'Ignore' || (error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      }
    }
    ex.headers.CamelFileNameProduced = path;
  };
}

export function fileConsumer(uri: EndpointUri) {
  uri.check(
    'delay',
    'initialDelay',
    'noop',
    'delete',
    'move',
    'moveFailed',
    'include',
    'exclude',
    'fileName',
    'autoCreate',
    'maxMessagesPerPoll',
    'readLock',
    'charset',
  );
  const directory = resolve(uri.path);
  const remove = uri.boolean('delete');
  const noop = uri.boolean('noop');
  const move = filename(uri.params.get('move') ?? '.camel');
  const failed = uri.params.has('moveFailed') ? filename(uri.params.get('moveFailed')!) : undefined;
  if ([remove, noop, uri.params.has('move')].filter(Boolean).length > 1)
    throw new CamelError('Choose one of noop, delete or move');
  const include = uri.params.has('include') ? new RegExp(uri.params.get('include')!, 'i') : undefined;
  const exclude = uri.params.has('exclude') ? new RegExp(uri.params.get('exclude')!, 'i') : undefined;
  const exact = uri.params.get('fileName');
  const initial = uri.duration('initialDelay', 1000);
  const delay = uri.duration('delay', 500, 1);
  const limit = uri.number('maxMessagesPerPoll', 0);
  const stable = uri.oneOf('readLock', ['none', 'changed'], 'none') === 'changed';
  const charset = uri.params.get('charset');
  if (charset !== null && !Buffer.isEncoding(charset)) throw new CamelError(`Unknown charset ${charset}`);
  const autoCreate = uri.boolean('autoCreate', true);
  const versionOf = (info: import('node:fs').Stats) =>
    [info.ino, info.size, info.mtimeMs, info.ctimeMs].join('-');
  async function unchanged(path: string, version: string) {
    try {
      return versionOf(await stat(path)) === version;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
      throw error;
    }
  }
  async function archive(name: string, target: string, version: string) {
    const dir = join(directory, target);
    await mkdir(dir, { recursive: true });
    const source = join(directory, name);
    if (!(await unchanged(source, version))) return;
    try {
      await copyFile(source, join(dir, name), constants.COPYFILE_EXCL);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      await copyFile(source, join(dir, name + '.' + randomUUID()), constants.COPYFILE_EXCL);
    }
    if (await unchanged(source, version)) await unlink(source);
  }
  return async (consume: Consume, report: Failure): Promise<Stop> => {
    if (autoCreate) await mkdir(directory, { recursive: true });
    const seen = new Map<string, string>();
    const candidates = new Map<string, string>();
    let stopping = false;
    const stop = schedule(
      initial,
      delay,
      async () => {
        const entries = await readdir(directory, { withFileTypes: true });
        entries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
        const present = new Set(entries.map((f) => f.name));
        for (const map of [seen, candidates])
          for (const name of map.keys()) if (!present.has(name)) map.delete(name);
        let count = 0;
        for (const entry of entries) {
          if (stopping || (limit && count >= limit)) break;
          const name = entry.name;
          if (
            !entry.isFile() ||
            name.startsWith('.') ||
            (exact !== null && name !== exact) ||
            include?.test(name) === false ||
            exclude?.test(name)
          )
            continue;
          const path = join(directory, name);
          let ex: Exchange | undefined;
          try {
            const details = await stat(path);
            const version = versionOf(details);
            if (seen.get(name) === version) continue;
            if (stable && candidates.get(name) !== version) {
              candidates.set(name, version);
              continue;
            }
            const bytes = await readFile(path);
            if (!(await unchanged(path, version))) continue;
            ex = new Exchange(
              charset ? bytes.toString(charset) : bytes,
              {
                CamelFileName: name,
                CamelFileNameOnly: name,
                CamelFilePath: path,
                CamelFileAbsolutePath: path,
                CamelFileParent: directory,
                CamelFileLength: details.size,
                CamelFileLastModified: details.mtimeMs,
              },
              'InOnly',
            );
            count++;
            try {
              await consume(ex);
            } catch (error) {
              if (failed) await archive(name, failed, version);
              throw error;
            }
            if (noop) seen.set(name, version);
            else if (remove) {
              if (await unchanged(path, version)) await unlink(path);
            } else await archive(name, move, version);
            candidates.delete(name);
          } catch (error) {
            report(asError(error), ex);
          }
        }
      },
      report,
    );
    return async () => {
      stopping = true;
      await stop();
    };
  };
}
