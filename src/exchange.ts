import { randomUUID } from 'node:crypto';

export type Headers = Record<string, unknown>;
export type ExchangePattern = 'InOnly' | 'InOut';
export type Awaitable<T> = T | PromiseLike<T>;
export type Processor<T = unknown> = (exchange: Exchange<T>) => Awaitable<void>;
export type Expression<T, R> = (exchange: Exchange<T>) => Awaitable<R>;
export type Value<T, R> = R | Expression<T, R>;
export type Predicate<T = unknown> = Expression<T, boolean>;

export function evaluate<T, R>(value: Value<T, R>, exchange: Exchange<T>): Awaitable<R> {
  return typeof value === 'function' ? (value as Expression<T, R>)(exchange) : value;
}

/** The two type parameters describe the body on entry and the reply. */
export interface Endpoint<Input, Reply = Input> {
  readonly uri: string;
  readonly _types?: (value: Input) => Reply;
}
export function endpoint<Input, Reply = Input>(uri: string): Endpoint<Input, Reply> {
  return Object.freeze({ uri });
}
export type Destination = string | { readonly uri: string };
export function address(target: Destination): string {
  return typeof target === 'string' ? target : target.uri;
}

const writes = new WeakMap<Headers, Set<string>>();
export function headerWritten(headers: Headers, name: string): boolean {
  return writes.get(headers)?.has(name.toLowerCase()) ?? false;
}

// Keep the first spelling when a processor sets the same header with different case.
function headerMap(values: Headers): Headers {
  const keys = new Map<string, string>();
  const changed = new Set<string>();
  const map = Object.create(null) as Headers;
  function resolve(key: string | symbol) {
    return typeof key === 'string' ? (keys.get(key.toLowerCase()) ?? key) : key;
  }
  const result = new Proxy(map, {
    get: (target, key) => Reflect.get(target, resolve(key)),
    has: (target, key) => Reflect.has(target, resolve(key)),
    set(target, key, value) {
      const name = resolve(key);
      if (typeof name === 'string') {
        keys.set(name.toLowerCase(), name);
        changed.add(name.toLowerCase());
      }
      return Reflect.set(target, name, value);
    },
    deleteProperty(target, key) {
      const name = resolve(key);
      if (typeof key === 'string') keys.delete(key.toLowerCase());
      return Reflect.deleteProperty(target, name);
    },
  });
  Object.assign(result, values);
  changed.clear();
  writes.set(result, changed);
  return result;
}

export class Exchange<T = unknown> {
  readonly id = randomUUID();
  readonly headers: Headers;
  readonly properties: Headers = Object.create(null);
  exception?: Error;
  routeStopped = false;
  /** @internal */
  deadLetterPath: readonly string[] | undefined;
  constructor(
    public body: T,
    headers: Headers = {},
    public pattern: ExchangePattern = 'InOut',
    readonly signal: AbortSignal = new AbortController().signal,
  ) {
    this.headers = headerMap(headers);
  }

  getHeader<R = unknown>(name: string): R | undefined {
    return this.headers[name] as R | undefined;
  }
  setHeader(name: string, value: unknown): this {
    if (value == null) delete this.headers[name];
    else this.headers[name] = value;
    return this;
  }
  getProperty<R = unknown>(name: string): R | undefined {
    return this.properties[name] as R | undefined;
  }
  setProperty(name: string, value: unknown): this {
    if (value == null) delete this.properties[name];
    else this.properties[name] = value;
    return this;
  }
  stop(): void {
    this.routeStopped = true;
  }

  /** A new message envelope. Object bodies and individual header values are shared. */
  copy<R = T>(body: R = this.body as unknown as R): Exchange<R> {
    const next = new Exchange(body, this.headers, this.pattern, this.signal);
    next.deadLetterPath = this.deadLetterPath;
    Object.assign(next.properties, this.properties, { CamelCorrelationId: this.id });
    return next;
  }

  /** @internal */
  replaceMessage(other: Exchange): void {
    this.body = other.body as T;
    for (const name of Object.keys(this.headers)) delete this.headers[name];
    Object.assign(this.headers, other.headers);
  }
}

export function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error), { cause: error });
}

export class CamelError extends Error {
  override name = 'CamelError';
}
export class ValidationError extends CamelError {
  override name = 'ValidationError';
}
export class TimeoutError extends CamelError {
  override name = 'TimeoutError';
}
export class QueueFullError extends CamelError {
  override name = 'QueueFullError';
}

export function textBody(body: unknown): string {
  if (body === null || body === undefined) return '';
  if (body instanceof Uint8Array) return Buffer.from(body).toString('utf8');
  if (typeof body === 'object') return JSON.stringify(body);
  return String(body);
}
