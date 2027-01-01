import { setTimeout as sleep } from 'node:timers/promises';
import {
  address,
  CamelError,
  evaluate,
  Exchange,
  textBody,
  ValidationError,
  type Awaitable,
  type Destination,
  type Endpoint,
  type Expression,
  type Predicate,
  type Processor,
  type Value,
} from './exchange.js';
import { template } from './expressions.js';
import {
  aggregateStep,
  fanOut,
  splitItems,
  streamSplit,
  type AggregateOptions,
  type FanOutOptions,
  type SplitOptions,
} from './patterns.js';
import { runSteps, validatePolicy, type ErrorPolicy, type Route, type Step } from './pipeline.js';
import { MemoryIdempotentRepository, type IdempotentRepository } from './repository.js';
import { checkNumber } from './uri.js';
import {
  circuitBreakerStep,
  loadBalanceStep,
  throttleStep,
  type CircuitBreakerOptions,
  type LoadBalancer,
  type ThrottleOptions,
} from './resilience.js';

interface BodyTypes {
  string: string;
  number: number;
  boolean: boolean;
  buffer: Buffer;
}
export type Configure<T> = (steps: Steps<T>) => void;
export interface IdempotentOptions {
  repository?: IdempotentRepository;
  skipDuplicate?: boolean;
  removeOnFailure?: boolean;
}
export interface DataFormat<T, R> {
  marshal: (value: T) => Awaitable<R>;
  /** Routes prefer this hook for encoders that also use exchange metadata. */
  marshalExchange?: (exchange: Exchange<T>) => Awaitable<R>;
  unmarshal: (data: R) => Awaitable<T>;
  /** Routes use this in place of unmarshal when a format also provides message metadata. */
  unmarshalExchange?: (exchange: Exchange<R>) => Awaitable<T>;
  contentType?: string;
}
// A format that handles null as well as T also works in routes carrying only T.
export type ExchangeEncoder<T, R> = {
  marshalExchange: (exchange: Exchange<T>) => Awaitable<R>;
  contentType?: string;
};
export type MarshalFormat<T, R> =
  | ExchangeEncoder<T, R>
  | DataFormat<T, R>
  | Pick<DataFormat<T, R>, 'marshal' | 'contentType' | 'marshalExchange'>;
export type UnmarshalFormat<T, R> = DataFormat<T, R> | Pick<DataFormat<T, R>, 'unmarshal' | 'unmarshalExchange'>;

function branch<T>(configure: Configure<T>, guard: () => void): Step[] {
  const steps: Step[] = [];
  configure(new Steps<T>(steps, guard));
  return steps;
}
function sendStep(target: string): Step {
  return { name: 'to', targets: [target], run: (ex, rt) => rt.send(target, ex) };
}
function dynamic<T>(value: Value<T, string>): Expression<T, string> {
  if (typeof value === 'function') return value;
  const read = template(value);
  return (ex) => textBody(read(ex));
}

export class Choice<T> {
  /** @internal */
  readonly cases: Array<{ test: Predicate<T>; steps: Step[] }> = [];
  /** @internal */
  fallback: Step[] | undefined;
  /** @internal */
  constructor(private readonly guard: () => void) {}
  when(test: Predicate<T>, configure: Configure<T>): this {
    this.guard();
    if (this.fallback) throw new CamelError('otherwise must be the last branch');
    this.cases.push({ test, steps: branch(configure, this.guard) });
    return this;
  }
  otherwise(configure: Configure<T>): this {
    this.guard();
    if (this.fallback) throw new CamelError('Only one otherwise branch is allowed');
    this.fallback = branch(configure, this.guard);
    return this;
  }
}

export class Steps<T = unknown> {
  /** @internal */
  constructor(
    private readonly steps: Step[],
    private readonly guard: () => void,
  ) {}
  private add<R = T>(step: Step): Steps<R> {
    this.guard();
    this.steps.push(step);
    return this as unknown as Steps<R>;
  }

  process(processor: Processor<T>): Steps<T> {
    return this.add({ name: 'process', run: (ex) => processor(ex as Exchange<T>) });
  }
  transform<R>(transform: (body: T, exchange: Exchange<T>) => Awaitable<R>): Steps<R> {
    return this.add<R>({
      name: 'transform',
      async run(ex) {
        ex.body = await transform(ex.body as T, ex as Exchange<T>);
      },
    });
  }
  setBody<R>(value: Value<T, R>): Steps<R> {
    return this.transform((_, ex) => evaluate(value, ex));
  }
  setHeader<R>(name: string, value: Value<T, R>): Steps<T> {
    return this.process(async (ex) => {
      ex.setHeader(name, await evaluate(value, ex));
    });
  }
  removeHeader(name: string): Steps<T> {
    return this.process((ex) => {
      delete ex.headers[name];
    });
  }
  removeHeaders(pattern = '*'): Steps<T> {
    const regex = new RegExp(
      '^' +
        pattern
          .split('*')
          .map((x) => x.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
          .join('.*') +
        '$',
      'i',
    );
    return this.process((ex) => {
      for (const name of Object.keys(ex.headers)) if (regex.test(name)) delete ex.headers[name];
    });
  }
  setProperty<R>(name: string, value: Value<T, R>): Steps<T> {
    return this.process(async (ex) => {
      ex.setProperty(name, await evaluate(value, ex));
    });
  }
  removeProperty(name: string): Steps<T> {
    return this.process((ex) => {
      delete ex.properties[name];
    });
  }
  to<R = T>(target: string | Endpoint<T, R>): Steps<R> {
    return this.add<R>(sendStep(address(target)));
  }
  toD<R = T>(target: Value<T, string>): Steps<R> {
    const resolve = dynamic(target);
    return this.add<R>({
      name: 'toD',
      async run(ex, rt) {
        await rt.send(await resolve(ex as Exchange<T>), ex);
      },
    });
  }
  log(message: Value<T, string>): Steps<T> {
    const resolve = dynamic(message);
    return this.add({
      name: 'log',
      async run(ex, rt) {
        rt.log(await resolve(ex as Exchange<T>), ex);
      },
    });
  }
  stop(): Steps<T> {
    return this.process((ex) => ex.stop());
  }
  throwException(error: Value<T, Error>): Steps<T> {
    return this.process(async (ex) => {
      throw await evaluate(error, ex);
    });
  }
  validate(test: Predicate<T>, message = 'Message validation failed'): Steps<T> {
    return this.process(async (ex) => {
      if (!(await test(ex))) throw new ValidationError(message);
    });
  }
  delay(duration: Value<T, number>): Steps<T> {
    return this.process(async (ex) => {
      const ms = checkNumber('delay', await evaluate(duration, ex));
      if (ms > 0) await sleep(ms, undefined, { signal: ex.signal });
    });
  }
  filter(test: Predicate<T>, configure?: Configure<T>): Steps<T> {
    const children = configure ? branch(configure, this.guard) : undefined;
    return this.add({
      name: 'filter',
      children: children ? [children] : [],
      async run(ex, rt) {
        const matched = await test(ex as Exchange<T>);
        ex.properties.CamelFilterMatched = Boolean(matched);
        if (children) {
          if (matched) await runSteps(children, ex, rt);
        } else if (!matched) ex.stop();
      },
    });
  }
  choice(configure: (choice: Choice<T>) => void): Steps<T> {
    const choice = new Choice<T>(this.guard);
    configure(choice);
    if (!choice.cases.length) throw new CamelError('Choice requires a when branch');
    const { cases, fallback } = choice;
    return this.add({
      name: 'choice',
      children: [...cases.map((c) => c.steps), fallback ?? []],
      async run(ex, rt) {
        for (const item of cases) {
          if (await item.test(ex as Exchange<T>)) return runSteps(item.steps, ex, rt);
        }
        if (fallback) await runSteps(fallback, ex, rt);
      },
    });
  }
  loop(count: Value<T, number>, configure: Configure<T>): Steps<T> {
    const children = branch(configure, this.guard);
    return this.add({
      name: 'loop',
      children: [children],
      async run(ex, rt) {
        const n = checkNumber('loop count', await evaluate(count, ex as Exchange<T>));
        ex.properties.CamelLoopSize = n;
        for (let i = 0; i < n && !ex.routeStopped; i++) {
          ex.properties.CamelLoopIndex = i;
          await runSteps(children, ex, rt);
        }
      },
    });
  }
  split<Item>(
    expression: Expression<T, Iterable<Item> | AsyncIterable<Item> | null | undefined>,
    configure: Configure<Item>,
    options: SplitOptions = {},
  ): Steps<T> {
    const children = branch(configure, this.guard);
    return this.add({
      name: 'split',
      children: [children],
      async run(ex, rt) {
        const value = await expression(ex as Exchange<T>);
        const invoke = (child: Exchange) => rt.fork(child, children);
        if (value != null && typeof value === 'object' && Symbol.asyncIterator in value) {
          await streamSplit(ex, value, invoke, options);
        } else if (options.streaming || options.lookahead === false) {
          const items =
            value != null && typeof value === 'object' && Symbol.iterator in value
              ? value
              : splitItems(value, options.delimiter);
          await streamSplit(ex, items, invoke, options);
        } else {
          await fanOut(ex, splitItems(value, options.delimiter), 'Split', invoke, options);
        }
      },
    });
  }
  throttle(maximum: number, options: ThrottleOptions = {}): Steps<T> {
    return this.add(throttleStep(maximum, options));
  }
  circuitBreaker<R = T>(
    target: string | Endpoint<T, R>,
    options: CircuitBreakerOptions<T, R> = {},
  ): Steps<R> {
    return this.add<R>(circuitBreakerStep(address(target), options));
  }
  loadBalance(targets: readonly Destination[], policy: LoadBalancer = 'roundRobin'): Steps<T> {
    return this.add(loadBalanceStep(targets.map(address), policy));
  }
  routingSlip(targets: Expression<T, string | readonly Destination[]>, delimiter = ','): Steps<T> {
    return this.add({
      name: 'routingSlip',
      async run(ex, rt) {
        const result = await targets(ex as Exchange<T>);
        const uris =
          typeof result === 'string'
            ? result
                .split(delimiter)
                .map((s) => s.trim())
                .filter(Boolean)
            : result.map(address);
        for (const uri of uris) {
          if (ex.routeStopped) break;
          ex.properties.CamelSlipEndpoint = uri;
          await runSteps([sendStep(uri)], ex, rt);
        }
      },
    });
  }
  multicast(targets: readonly Destination[], options: FanOutOptions = {}): Steps<T> {
    const uris = targets.map(address);
    return this.add({
      name: 'multicast',
      targets: uris,
      run: (ex, rt) => fanOut(ex, uris, 'Multicast', (child, i) => rt.sendIsolated(uris[i]!, child), options),
    });
  }
  recipientList(
    targets: Expression<T, string | readonly Destination[]>,
    options: FanOutOptions = {},
  ): Steps<T> {
    return this.add({
      name: 'recipientList',
      async run(ex, rt) {
        const result = await targets(ex as Exchange<T>);
        const uris =
          typeof result === 'string'
            ? result
                .split(',')
                .map((x) => x.trim())
                .filter(Boolean)
            : result.map(address);
        await fanOut(ex, uris, 'Multicast', (child, i) => rt.sendIsolated(uris[i]!, child), options);
      },
    });
  }
  wireTap(target: Destination, prepare?: Processor<T>): Steps<T> {
    const step = sendStep(address(target));
    return this.add({
      name: 'wireTap',
      children: [[step]],
      run(ex, rt) {
        const copy = ex.copy() as Exchange<T>;
        copy.pattern = 'InOnly';
        rt.background(copy, async () => {
          await prepare?.(copy);
          await rt.fork(copy, [step]);
        });
      },
    });
  }
  enrich<R, U>(
    target: string | Endpoint<T, R>,
    merge: (original: T, reply: R, resource: Exchange<R>) => Awaitable<U>,
  ): Steps<U> {
    const uri = address(target);
    return this.add<U>({
      name: 'enrich',
      targets: [uri],
      async run(ex, rt) {
        const copy = ex.copy() as Exchange<R>;
        copy.pattern = 'InOut';
        await rt.sendIsolated(uri, copy);
        ex.body = await merge(ex.body as T, copy.body, copy);
      },
    });
  }
  aggregate(key: Expression<T, unknown>, options: AggregateOptions, configure: Configure<T[]>): Steps<T> {
    return this.add(aggregateStep(key, options, branch(configure, this.guard)));
  }
  idempotentConsumer(key: Expression<T, unknown>, options: IdempotentOptions = {}): Steps<T> {
    const repo = options.repository ?? new MemoryIdempotentRepository();
    return this.add({
      name: 'idempotentConsumer',
      async run(ex, rt) {
        const value = await key(ex as Exchange<T>);
        if (value == null) throw new CamelError('Missing idempotency key');
        const id = String(value);
        if (!(await repo.add(id))) {
          ex.properties.CamelDuplicateMessage = true;
          if (options.skipDuplicate !== false) ex.stop();
          return;
        }
        rt.unit.finalizers.push((success) =>
          success || options.removeOnFailure === false ? repo.confirm(id) : repo.remove(id),
        );
      },
    });
  }
  marshal(format: 'json'): Steps<string>;
  marshal<R>(format: ExchangeEncoder<T, R>): Steps<R>;
  marshal<R>(format: MarshalFormat<T, R>): Steps<R>;
  marshal<R>(format: 'json' | MarshalFormat<T, R>): Steps<R | string> {
    return this.transform(async (value, ex) => {
      if (format === 'json') {
        const encoded = JSON.stringify(value);
        if (encoded === undefined) throw new CamelError('Body cannot be serialized as JSON');
        ex.setHeader('Content-Type', 'application/json');
        return encoded;
      }
      let encoded: R;
      if (format.marshalExchange) {
        encoded = await format.marshalExchange(ex);
      } else if ('marshal' in format) {
        encoded = await format.marshal(value);
      } else {
        throw new CamelError('Expected a message encoder');
      }
      if (format.contentType) ex.setHeader('Content-Type', format.contentType);
      return encoded;
    });
  }
  unmarshal<R = unknown>(format: 'json' | UnmarshalFormat<R, T>): Steps<R> {
    return this.transform((value, ex) => {
      if (format === 'json') return JSON.parse(textBody(value)) as R;
      return format.unmarshalExchange ? format.unmarshalExchange(ex) : format.unmarshal(value);
    });
  }
  convertBodyTo<K extends keyof BodyTypes>(kind: K): Steps<BodyTypes[K]> {
    return this.transform<unknown>((value) => {
      if (kind === 'buffer' && value instanceof Uint8Array) return Buffer.from(value);
      const text = textBody(value);
      if (kind === 'string') return text;
      if (kind === 'buffer') return Buffer.from(text);
      if (kind === 'number' && text.trim() !== '' && Number.isFinite(Number(text))) return Number(text);
      if (kind === 'boolean' && /^(true|false)$/i.test(text)) return text.toLowerCase() === 'true';
      throw new CamelError(`Cannot convert body to ${kind}`);
    }) as Steps<BodyTypes[K]>;
  }
}

export class RouteBuilder<T = unknown> extends Steps<T> {
  /** @internal */
  constructor(
    private readonly route: Route,
    private readonly check: () => void,
  ) {
    super(route.steps, check);
  }
  routeId(id: string): this {
    this.check();
    if (!id.trim()) throw new CamelError('Route id is required');
    this.route.id = id;
    return this;
  }
  errorHandler(policy: ErrorPolicy): this {
    this.check();
    validatePolicy(policy);
    this.route.policy = { ...policy };
    return this;
  }
  onException(matches: (error: Error) => boolean, policy: ErrorPolicy): this {
    this.check();
    validatePolicy(policy);
    this.route.exceptions.push({ matches, policy: { ...policy } });
    return this;
  }
  onCompletion(processor: Processor): this {
    this.check();
    this.route.completions.push(processor);
    return this;
  }
}
