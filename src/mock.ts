import { deepStrictEqual, strictEqual } from 'node:assert';
import { Exchange, TimeoutError } from './exchange.js';
import { checkNumber } from './uri.js';

function snapshot<T>(value: T): T {
  if (Buffer.isBuffer(value)) return Buffer.from(value) as T;
  try {
    return structuredClone(value);
  } catch {
    return value;
  }
}

export class MockEndpoint<T = unknown> {
  private readonly messages: Exchange<T>[] = [];
  private readonly listeners = new Set<() => void>();
  private expectedCount: number | undefined;
  private expectedBodies: T[] | undefined;
  private readonly expectedHeaders = new Map<string, unknown>();
  constructor(readonly uri: string) {}

  get received(): readonly Exchange<T>[] {
    return this.messages;
  }
  get receivedCounter(): number {
    return this.messages.length;
  }
  get bodies(): T[] {
    return this.messages.map((m) => m.body);
  }

  /** @internal */
  record(exchange: Exchange<T>): void {
    const copy = exchange.copy(snapshot(exchange.body));
    Object.assign(copy.headers, snapshot({ ...exchange.headers }));
    delete copy.properties.CamelCorrelationId;
    Object.assign(copy.properties, snapshot({ ...exchange.properties }));
    this.messages.push(copy);
    for (const listener of this.listeners) listener();
  }
  reset(): this {
    this.messages.length = 0;
    this.expectedCount = undefined;
    this.expectedBodies = undefined;
    this.expectedHeaders.clear();
    return this;
  }
  expectedMessageCount(count: number): this {
    this.expectedCount = checkNumber('count', count);
    return this;
  }
  expectedBodiesReceived(...values: T[]): this {
    this.expectedBodies = values;
    return this.expectedMessageCount(values.length);
  }
  expectedHeaderReceived(name: string, value: unknown): this {
    this.expectedHeaders.set(name, value);
    this.expectedCount ??= 1;
    return this;
  }
  async waitForCount(count: number, timeout = 2000): Promise<readonly Exchange<T>[]> {
    checkNumber('count', count);
    checkNumber('timeout', timeout);
    if (this.messages.length < count)
      await new Promise<void>((resolve, reject) => {
        const listener = () => {
          if (this.messages.length < count) return;
          clearTimeout(timer);
          this.listeners.delete(listener);
          resolve();
        };
        const timer = setTimeout(() => {
          this.listeners.delete(listener);
          reject(
            new TimeoutError(`${this.uri} expected ${count} messages, received ${this.receivedCounter}`),
          );
        }, timeout);
        this.listeners.add(listener);
      });
    return this.received;
  }
  async assertIsSatisfied(timeout = 2000): Promise<void> {
    if (this.expectedCount !== undefined) {
      await this.waitForCount(this.expectedCount, timeout);
      strictEqual(this.receivedCounter, this.expectedCount, this.uri);
    }
    if (this.expectedBodies) deepStrictEqual(this.bodies, this.expectedBodies, this.uri);
    for (const [key, value] of this.expectedHeaders) {
      for (const message of this.received)
        deepStrictEqual(message.headers[key], value, `${this.uri} header ${key}`);
    }
  }
}
