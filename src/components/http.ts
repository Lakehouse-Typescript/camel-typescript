import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { asError, CamelError, Exchange, headerWritten, textBody, type Headers } from '../exchange.js';
import { checkNumber, type EndpointUri } from '../uri.js';
import type { Consume, Failure, Stop } from './sources.js';

export interface HttpOptions {
  host?: string;
  port?: number;
  maxRequestBytes?: number;
  maxResponseBytes?: number;
  timeout?: number;
}

export class HttpOperationFailedError extends CamelError {
  override name = 'HttpOperationFailedError';
  constructor(
    readonly statusCode: number,
    readonly responseBody: Buffer,
    readonly responseHeaders: Record<string, string>,
  ) {
    super(`HTTP request failed with status ${statusCode}`);
  }
}

const internal =
  /^(?:camel|host$|connection$|content-length$|transfer-encoding$|upgrade$|keep-alive$|proxy-connection$|te$|trailer$|expect$)/i;
function binary(value: unknown): Buffer {
  return value instanceof Uint8Array ? Buffer.from(value) : Buffer.from(textBody(value));
}

export function httpProducer(uri: EndpointUri, options: HttpOptions) {
  const url = new URL(uri.uri);
  if (!url.hostname) throw new CamelError('Missing HTTP host');
  const method = uri.params.get('httpMethod');
  const shouldThrow = uri.boolean('throwExceptionOnFailure', true);
  const follow = uri.boolean('followRedirects');
  const timeout = uri.duration('responseTimeout', options.timeout ?? 30_000);
  const limit = checkNumber('maxResponseBytes', options.maxResponseBytes ?? 16 * 1024 * 1024, 1);
  const controls = ['httpMethod', 'throwExceptionOnFailure', 'followRedirects', 'responseTimeout'];
  if (controls.some((k) => url.searchParams.has(k))) for (const key of controls) url.searchParams.delete(key);
  return async (ex: Exchange) => {
    const verb = String(
      method ?? ex.headers.CamelHttpMethod ?? (ex.body == null ? 'GET' : 'POST'),
    ).toUpperCase();
    const headers = new Headers();
    const inbound = ex.properties.CamelHttpInboundHeaders as Headers | undefined;
    for (const [name, value] of Object.entries(ex.headers)) {
      if (internal.test(name) || value == null || typeof value === 'object') continue;
      if (inbound && inbound[name] === value && !/^(accept|content-type)$/i.test(name)) continue;
      headers.set(name, String(value));
    }
    const signal = timeout ? AbortSignal.any([ex.signal, AbortSignal.timeout(timeout)]) : ex.signal;
    const init: RequestInit = { method: verb, headers, signal, redirect: follow ? 'follow' : 'manual' };
    if (verb !== 'GET' && verb !== 'HEAD' && ex.body != null) {
      if (typeof ex.body === 'object' && !(ex.body instanceof Uint8Array) && !headers.has('Content-Type'))
        headers.set('Content-Type', 'application/json');
      init.body = new Uint8Array(binary(ex.body));
    }
    const response = await fetch(url, init);
    const chunks: Uint8Array[] = [];
    let size = 0;
    if (response.body) {
      for await (const chunk of response.body) {
        size += chunk.byteLength;
        if (size > limit) throw new CamelError(`HTTP response exceeds ${limit} bytes`);
        chunks.push(chunk);
      }
    }
    const result = Buffer.concat(chunks);
    const responseHeaders = Object.fromEntries(response.headers);
    if (shouldThrow && !response.ok)
      throw new HttpOperationFailedError(response.status, result, responseHeaders);
    for (const [key, value] of Object.entries(responseHeaders)) {
      if (!internal.test(key) && key !== 'content-encoding') ex.headers[key] = value;
    }
    ex.headers.CamelHttpResponseCode = response.status;
    ex.headers.CamelHttpResponseText = response.statusText;
    ex.body = result;
  };
}

interface Handler {
  parts: string[];
  methods: Set<string>;
  consume: Consume;
  score: number;
  shape: string;
}
const variable = /^\{([a-zA-Z_][\w-]*)\}$/;
export function httpConsumer(uri: EndpointUri, consume: Consume): Handler {
  uri.check('httpMethodRestrict');
  const methods = new Set(
    uri.params
      .get('httpMethodRestrict')
      ?.toUpperCase()
      .split(',')
      .map((x) => x.trim()) ?? [],
  );
  if (!uri.path.startsWith('/') || [...methods].some((method) => !/^[A-Z]+$/.test(method)))
    throw new CamelError(`Invalid HTTP listener ${uri.uri}`);
  const parts = uri.path.split('/');
  const fields = new Set<string>();
  for (const part of parts) {
    if (variable.test(part)) {
      if (fields.has(part)) throw new CamelError(`Duplicate HTTP path parameter ${part}`);
      fields.add(part);
    } else if (/[{}]/.test(part)) throw new CamelError(`Invalid HTTP path ${uri.path}`);
  }
  const shape = parts.map((p) => (variable.test(p) ? '{}' : p)).join('/');
  return { parts, methods, consume, shape, score: parts.length - fields.size };
}

export function checkHandlers(handlers: Handler[]): void {
  for (const [index, handler] of handlers.entries()) {
    for (const other of handlers.slice(0, index)) {
      if (
        handler.shape === other.shape &&
        (!handler.methods.size ||
          !other.methods.size ||
          [...handler.methods].some((m) => other.methods.has(m)))
      ) {
        throw new CamelError(`Duplicate HTTP consumer for ${handler.shape}`);
      }
    }
  }
}

function pathParams(handler: Handler, parts: string[]): Headers | undefined {
  if (handler.parts.length !== parts.length) return;
  const params: Headers = Object.create(null);
  for (const [i, part] of handler.parts.entries()) {
    const field = variable.exec(part);
    if (field && parts[i]) params[field[1]!] = parts[i]!;
    else if (part !== parts[i]) return;
  }
  return params;
}

export async function listenHttp(
  handlers: Handler[],
  options: HttpOptions,
  report: Failure,
): Promise<{ url: string; stop: Stop }> {
  const host = options.host ?? '127.0.0.1';
  const port = checkNumber('port', options.port ?? 0, 0, 65535);
  const max = checkNumber('maxRequestBytes', options.maxRequestBytes ?? 1024 * 1024, 1);
  handlers.sort((a, b) => b.score - a.score);
  async function serve(req: IncomingMessage, res: ServerResponse) {
    let ex: Exchange | undefined;
    const fail = (status: number, text: string) => {
      if (!res.headersSent && !res.destroyed)
        res.writeHead(status, { 'content-type': 'text/plain; charset=utf-8' }).end(text);
    };
    try {
      let url: URL;
      let parts: string[];
      try {
        url = new URL(req.url ?? '/', 'http://localhost');
        parts = url.pathname.split('/').map(decodeURIComponent);
      } catch {
        return fail(400, 'Invalid request path');
      }
      const method = req.method ?? 'GET';
      let matched = false;
      for (const handler of handlers) {
        const params = pathParams(handler, parts);
        if (!params) continue;
        matched = true;
        if (handler.methods.size && !handler.methods.has(method)) continue;
        if (Number(req.headers['content-length']) > max) return fail(413, 'Request body too large');
        const chunks: Buffer[] = [];
        let size = 0;
        for await (const chunk of req.iterator({ destroyOnReturn: false })) {
          size += chunk.length;
          if (size > max) {
            req.resume();
            return fail(413, 'Request body too large');
          }
          chunks.push(chunk);
        }
        const controller = new AbortController();
        res.once('close', () => {
          if (!res.writableEnded) controller.abort();
        });
        const headers: Headers = Object.create(null);
        for (const [name, value] of Object.entries(req.headers))
          if (!internal.test(name)) headers[name] = value;
        for (const [name, value] of url.searchParams)
          if (!internal.test(name) && !Object.hasOwn(headers, name.toLowerCase())) headers[name] = value;
        Object.assign(headers, params, {
          CamelHttpMethod: method,
          CamelHttpPath: url.pathname,
          CamelHttpUri: req.url,
          CamelHttpQuery: url.search.slice(1),
        });
        ex = new Exchange(size ? Buffer.concat(chunks) : null, headers, 'InOut', controller.signal);
        const inbound = { ...ex.headers };
        ex.properties.CamelHttpInboundHeaders = inbound;
        await handler.consume(ex);
        if (res.destroyed) return;
        const code = Number(ex.headers.CamelHttpResponseCode ?? (ex.body == null ? 204 : 200));
        if (!Number.isInteger(code) || code < 200 || code > 599)
          throw new CamelError('Invalid HTTP response status');
        const output = ex.body == null ? undefined : binary(ex.body);
        for (const [name, value] of Object.entries(ex.headers)) {
          if (
            internal.test(name) ||
            value == null ||
            typeof value === 'object' ||
            (inbound[name] === value &&
              !(name.toLowerCase() === 'content-type' && headerWritten(ex.headers, name)))
          )
            continue;
          res.setHeader(name, String(value));
        }
        if (output && !res.hasHeader('content-type')) {
          res.setHeader(
            'content-type',
            ex.body instanceof Uint8Array
              ? 'application/octet-stream'
              : typeof ex.body === 'object'
                ? 'application/json; charset=utf-8'
                : 'text/plain; charset=utf-8',
          );
        }
        res.statusCode = code;
        res.end(method === 'HEAD' || code === 204 || code === 304 ? undefined : output);
        return;
      }
      fail(matched ? 405 : 404, matched ? 'Method not allowed' : 'Not found');
    } catch (error) {
      report(asError(error), ex);
      fail(500, 'Internal server error');
    }
  }
  const server = createServer((req, res) => {
    void serve(req, res);
  });
  server.listen(port, host);
  await once(server, 'listening');
  const address = server.address();
  if (!address || typeof address === 'string') throw new CamelError('Expected a TCP listener');
  const url = `http://${host.includes(':') ? '[' + host + ']' : host}:${address.port}`;
  return {
    url,
    stop: () =>
      new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve()))),
  };
}
