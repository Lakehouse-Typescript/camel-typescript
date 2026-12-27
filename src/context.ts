import { RouteBuilder } from './builder.js';
import {
  address,
  asError,
  CamelError,
  Exchange,
  textBody,
  type Awaitable,
  type Destination,
  type Endpoint,
  type Headers,
} from './exchange.js';
import { MockEndpoint } from './mock.js';
import {
  runSteps,
  UnitOfWork,
  unwrap,
  validatePolicy,
  walk,
  type ErrorPolicy,
  type Route,
  type RouteStats,
  type Runtime,
  type Step,
} from './pipeline.js';
import { checkNumber, EndpointUri, resolveProperties, type Properties } from './uri.js';
import { fileConsumer, fileProducer } from './components/file.js';
import {
  checkHandlers,
  httpConsumer,
  httpProducer,
  listenHttp,
  type HttpOptions,
} from './components/http.js';
import { consumerOptions, producerOptions, SedaQueue } from './components/seda.js';
import { startTimer, timerOptions, type Consume, type Failure, type Stop } from './components/sources.js';

export interface Component {
  validate?: (uri: EndpointUri, role: 'producer' | 'consumer') => void;
  produce?: (uri: EndpointUri, exchange: Exchange) => Awaitable<void>;
  start?: (uri: EndpointUri, consume: Consume, report: Failure) => Awaitable<Stop>;
}
export interface ContextOptions {
  properties?: Properties;
  errorHandler?: ErrorPolicy;
  http?: HttpOptions;
  logger?: (message: string, exchange: Exchange) => void;
  onError?: Failure;
  maxRouteDepth?: number;
  producerCacheSize?: number;
}
export type ContextStatus = 'stopped' | 'starting' | 'started' | 'stopping';
export interface RouteInfo {
  id: string;
  from: string;
  steps: string[];
  stats: Readonly<RouteStats>;
}
type Producer = (ex: Exchange, unit: UnitOfWork, depth: number) => Awaitable<void>;
type Bean = (body: unknown, exchange: Exchange) => Awaitable<unknown>;
const builtins = new Set([
  'direct',
  'seda',
  'file',
  'timer',
  'platform-http',
  'http',
  'https',
  'mock',
  'log',
  'bean',
]);

export abstract class ProducerTemplate {
  abstract send(target: Destination, exchange: Exchange): Promise<void>;

  async sendBody<T>(
    target: string | Endpoint<T, unknown>,
    body: NoInfer<T>,
    headers: Headers = {},
    signal?: AbortSignal,
  ): Promise<void> {
    await this.send(target, new Exchange(body, headers, 'InOnly', signal));
  }
  request<T, R>(
    target: Endpoint<T, R>,
    body: NoInfer<T>,
    headers?: Headers,
    signal?: AbortSignal,
  ): Promise<Exchange<R>>;
  request<R = unknown>(
    target: string,
    body: unknown,
    headers?: Headers,
    signal?: AbortSignal,
  ): Promise<Exchange<R>>;
  async request(
    target: Destination,
    body: unknown,
    headers: Headers = {},
    signal?: AbortSignal,
  ): Promise<Exchange> {
    const ex = new Exchange(body, headers, 'InOut', signal);
    await this.send(target, ex);
    return ex;
  }
  requestBody<T, R>(
    target: Endpoint<T, R>,
    body: NoInfer<T>,
    headers?: Headers,
    signal?: AbortSignal,
  ): Promise<R>;
  requestBody<R = unknown>(
    target: string,
    body: unknown,
    headers?: Headers,
    signal?: AbortSignal,
  ): Promise<R>;
  async requestBody(
    target: Destination,
    body: unknown,
    headers: Headers = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    return (await this.request(address(target), body, headers, signal)).body;
  }
}

export class CamelContext extends ProducerTemplate {
  private state: ContextStatus = 'stopped';
  private readonly definitions: Route[] = [];
  private readonly components = new Map<string, Component>();
  private readonly beans = new Map<string, Bean>();
  private readonly mocks = new Map<string, MockEndpoint>();
  private readonly direct = new Map<string, Route>();
  private readonly queues = new Map<string, SedaQueue>();
  private readonly producers = new Map<string, Producer>();
  private readonly pending = new Set<Promise<unknown>>();
  private readonly stops: Stop[] = [];
  private readonly properties: Properties;
  private readonly defaultPolicy: ErrorPolicy;
  private readonly log: (message: string, exchange: Exchange) => void;
  private readonly depthLimit: number;
  private readonly cacheSize: number;
  private readonly http: HttpOptions;
  private transition: Promise<void> = Promise.resolve();
  private baseUrl: string | undefined;

  constructor(private readonly options: ContextOptions = {}) {
    super();
    this.properties = { ...options.properties };
    this.defaultPolicy = { ...options.errorHandler };
    validatePolicy(this.defaultPolicy);
    this.log = options.logger ?? ((message) => console.log(message));
    this.depthLimit = checkNumber('maxRouteDepth', options.maxRouteDepth ?? 100, 1);
    this.cacheSize = checkNumber('producerCacheSize', options.producerCacheSize ?? 1000);
    this.http = { ...options.http };
  }
  get status(): ContextStatus {
    return this.state;
  }
  get httpUrl(): string | undefined {
    return this.baseUrl;
  }
  get routes(): RouteInfo[] {
    return this.definitions.map((route) => ({
      id: route.id,
      from: route.from,
      steps: [...walk(route.steps)].map((step) => step.name),
      stats: { ...route.stats },
    }));
  }
  createProducerTemplate(): ProducerTemplate {
    return this;
  }
  resolvePropertyPlaceholders(value: string): string {
    return resolveProperties(value, this.properties);
  }
  private uri(value: string): EndpointUri {
    return new EndpointUri(this.resolvePropertyPlaceholders(value));
  }
  private readonly guard = () => {
    if (this.state !== 'stopped') throw new CamelError('Configure routes while the context is stopped');
  };
  private readonly report: Failure = (error, ex) => {
    if (this.options.onError) {
      try {
        this.options.onError(error, ex);
        return;
      } catch (cause) {
        console.error(cause);
      }
    }
    console.error(error);
  };
  from<T = unknown>(source: string | Endpoint<T, unknown>): RouteBuilder<T> {
    this.guard();
    const route: Route = {
      id: `route${this.definitions.length + 1}`,
      from: address(source),
      steps: [],
      exceptions: [],
      completions: [],
      stats: { received: 0, inFlight: 0, completed: 0, failed: 0, redelivered: 0, handled: 0 },
    };
    this.definitions.push(route);
    return new RouteBuilder<T>(route, this.guard);
  }
  registerComponent(scheme: string, component: Component): this {
    this.guard();
    if (!/^[a-z][a-z0-9+.-]*$/.test(scheme) || builtins.has(scheme) || this.components.has(scheme)) {
      throw new CamelError(`Invalid or duplicate component "${scheme}"`);
    }
    this.components.set(scheme, component);
    return this;
  }
  bind<T, R>(name: string, bean: (body: T, exchange: Exchange<T>) => Awaitable<R>): this {
    this.guard();
    if (!name || this.beans.has(name)) throw new CamelError(`Invalid or duplicate bean "${name}"`);
    this.beans.set(name, bean as Bean);
    return this;
  }
  getMockEndpoint<T = unknown>(uri: string): MockEndpoint<T> {
    const parsed = this.uri(uri);
    if (parsed.scheme !== 'mock') throw new CamelError('Expected a mock endpoint');
    parsed.check();
    let mock = this.mocks.get(parsed.key);
    if (!mock) {
      mock = new MockEndpoint(parsed.key);
      this.mocks.set(parsed.key, mock);
    }
    return mock as MockEndpoint<T>;
  }
  async assertIsSatisfied(timeout = 2000): Promise<void> {
    await Promise.all([...this.mocks.values()].map((mock) => mock.assertIsSatisfied(timeout)));
  }
  queueSize(uri: string): number {
    const queue = this.queues.get(this.uri(uri).key);
    if (!queue) throw new CamelError(`Unknown queue ${uri}`);
    return queue.depth;
  }

  private createProducer(uri: EndpointUri): Producer {
    switch (uri.scheme) {
      case 'direct': {
        uri.check('failIfNoConsumers');
        const fail = uri.boolean('failIfNoConsumers', true);
        return async (ex, unit, depth) => {
          const route = this.direct.get(uri.key);
          if (route) await this.runRoute(route, ex, unit, depth + 1);
          else if (fail) throw new CamelError(`No consumer for ${uri.key}`);
        };
      }
      case 'seda': {
        const options = producerOptions(uri);
        return async (ex) => {
          const queue = this.queues.get(uri.key);
          if (queue) await queue.enqueue(uri, ex, options);
          else if (!options.missing) throw new CamelError(`No consumer for ${uri.key}`);
        };
      }
      case 'file':
        return fileProducer(uri);
      case 'https':
      case 'http':
        return httpProducer(uri, this.http);
      case 'mock': {
        const mock = this.getMockEndpoint(uri.key);
        uri.check();
        return (ex) => mock.record(ex);
      }
      case 'log': {
        uri.check('showHeaders', 'showBody');
        const includeHeaders = uri.boolean('showHeaders');
        const includeBody = uri.boolean('showBody', true);
        return (ex) =>
          this.log(
            `[${uri.path}] ${includeBody ? textBody(ex.body) : ''}${includeHeaders ? ' ' + JSON.stringify({ ...ex.headers }) : ''}`,
            ex,
          );
      }
      case 'bean': {
        uri.check();
        const bean = this.beans.get(uri.path);
        if (!bean) throw new CamelError(`Unknown bean "${uri.path}"`);
        return async (ex) => {
          const result = await bean(ex.body, ex);
          if (result !== undefined) ex.body = result;
        };
      }
      default: {
        const component = this.components.get(uri.scheme);
        if (!component?.produce) throw new CamelError(`Unknown producer component "${uri.scheme}"`);
        component.validate?.(uri, 'producer');
        return (ex) => component.produce!(uri, ex);
      }
    }
  }

  private async dispatch(target: string, ex: Exchange, unit: UnitOfWork, depth: number): Promise<void> {
    ex.signal.throwIfAborted();
    let producer = this.producers.get(target);
    if (!producer) {
      producer = this.createProducer(this.uri(target));
      if (this.cacheSize) {
        if (this.producers.size >= this.cacheSize) this.producers.delete(this.producers.keys().next().value!);
        this.producers.set(target, producer);
      }
    }
    await producer(ex, unit, depth);
    ex.signal.throwIfAborted();
  }

  private plan() {
    const ids = new Set<string>();
    const unique = new Set<string>();
    const endpoints = this.definitions.map((route) => {
      if (ids.has(route.id)) throw new CamelError(`Duplicate route id "${route.id}"`);
      ids.add(route.id);
      const uri = this.uri(route.from);
      if (uri.scheme !== 'platform-http' && unique.has(uri.key))
        throw new CamelError(`Duplicate consumer ${uri.key}`);
      unique.add(uri.key);
      const consume = (ex: Exchange) =>
        this.track(() => this.withUnit(ex, (unit) => this.runRoute(route, ex, unit, 1)));
      switch (uri.scheme) {
        case 'direct':
          uri.check();
          break;
        case 'seda':
          consumerOptions(uri);
          break;
        case 'timer':
          timerOptions(uri);
          break;
        case 'file':
          fileConsumer(uri);
          break;
        case 'platform-http':
          break;
        default: {
          const component = this.components.get(uri.scheme);
          if (!component?.start) throw new CamelError(`Unknown consumer component "${uri.scheme}"`);
          component.validate?.(uri, 'consumer');
        }
      }
      return { route, uri, consume };
    });
    const handlers = endpoints
      .filter(({ uri }) => uri.scheme === 'platform-http')
      .map(({ uri, consume }) => httpConsumer(uri, consume));
    checkHandlers(handlers);
    for (const route of this.definitions) {
      const policies = [route.policy ?? this.defaultPolicy, ...route.exceptions.map((e) => e.policy)];
      const targets = [...walk(route.steps)].flatMap((step) => step.targets ?? []);
      for (const policy of policies) if (policy.deadLetterUri) targets.push(policy.deadLetterUri);
      for (const value of targets) {
        const uri = this.uri(value);
        this.createProducer(uri);
        if (
          !unique.has(uri.key) &&
          ((uri.scheme === 'direct' && uri.boolean('failIfNoConsumers', true)) ||
            (uri.scheme === 'seda' && !uri.boolean('discardIfNoConsumers')))
        ) {
          throw new CamelError(`Route ${route.id} has no consumer for ${uri.key}`);
        }
      }
    }
    return { endpoints, handlers };
  }
  validate(): void {
    this.plan();
  }

  start(): Promise<void> {
    if (this.state === 'started' || this.state === 'starting') return this.transition;
    if (this.state === 'stopping') return this.transition.then(() => this.start());
    this.state = 'starting';
    this.transition = Promise.resolve().then(async () => {
      try {
        const { endpoints, handlers } = this.plan();
        for (const { route, uri, consume } of endpoints) {
          if (uri.scheme === 'direct') this.direct.set(uri.key, route);
          if (uri.scheme === 'seda') this.queues.set(uri.key, new SedaQueue(uri, consume, this.background));
        }
        for (const { uri, consume } of endpoints) {
          const component = this.components.get(uri.scheme);
          if (component?.start) this.stops.push(await component.start(uri, consume, this.report));
          if (uri.scheme === 'file') this.stops.push(await fileConsumer(uri)(consume, this.report));
        }
        if (handlers.length) {
          const listener = await listenHttp(handlers, this.http, this.report);
          this.baseUrl = listener.url;
          this.stops.push(listener.stop);
        }
        for (const { uri, consume } of endpoints) {
          if (uri.scheme === 'timer') this.stops.push(startTimer(uri, consume, this.report));
        }
        this.state = 'started';
      } catch (error) {
        try {
          await this.cleanup();
        } catch (cleanup) {
          throw new AggregateError([error, cleanup], 'Startup and rollback failed');
        }
        throw error;
      }
    });
    return this.transition;
  }

  stop(): Promise<void> {
    if (this.state === 'stopped') return Promise.resolve();
    if (this.state === 'stopping') return this.transition;
    if (this.state === 'starting')
      return this.transition.then(
        () => this.stop(),
        () => {},
      );
    this.state = 'stopping';
    this.transition = Promise.resolve().then(() => this.cleanup());
    return this.transition;
  }
  async [Symbol.asyncDispose](): Promise<void> {
    await this.stop();
  }

  private async cleanup(): Promise<void> {
    const errors: unknown[] = [];
    try {
      const results = await Promise.allSettled(
        this.stops
          .splice(0)
          .reverse()
          .map(async (stop) => stop()),
      );
      for (const result of results) if (result.status === 'rejected') errors.push(result.reason);
      await this.awaitIdle();
      for (const route of this.definitions)
        for (const step of walk(route.steps)) {
          try {
            await step.close?.();
          } catch (error) {
            errors.push(unwrap(error));
          }
        }
      await this.awaitIdle();
    } finally {
      this.queues.clear();
      this.direct.clear();
      this.producers.clear();
      this.baseUrl = undefined;
      this.state = 'stopped';
    }
    if (errors.length) throw new AggregateError(errors, 'Context shutdown failed');
  }

  private track(operation: () => Promise<void>): Promise<void> {
    const result = Promise.resolve().then(operation);
    this.pending.add(result);
    const done = () => {
      this.pending.delete(result);
    };
    result.then(done, done);
    return result;
  }
  private readonly background = (ex: Exchange, operation: () => Promise<void>) => {
    void this.track(operation).catch((error) => this.report(unwrap(error), ex));
  };
  async awaitIdle(): Promise<void> {
    while (this.pending.size) await Promise.allSettled([...this.pending]);
  }

  private async withUnit(ex: Exchange, operation: (unit: UnitOfWork) => Promise<void>): Promise<void> {
    const unit = new UnitOfWork(ex);
    try {
      await operation(unit);
    } catch (error) {
      ex.exception = unwrap(error);
      try {
        await unit.complete(false);
      } catch (cleanup) {
        throw new AggregateError([ex.exception, cleanup], 'Delivery and rollback failed');
      }
      throw error;
    }
    await unit.complete(true);
  }

  private runtime(route: Route, unit: UnitOfWork, depth: number): Runtime {
    return {
      route,
      unit,
      policy: route.policy ?? this.defaultPolicy,
      log: this.log,
      background: this.background,
      send: (uri, ex) => this.dispatch(uri, ex, unit, depth),
      sendIsolated: (uri, ex) => this.withUnit(ex, (child) => this.dispatch(uri, ex, child, depth)),
      fork: (ex, steps: Step[]) =>
        this.withUnit(ex, (child) => runSteps(steps, ex, this.runtime(route, child, depth))),
    };
  }
  private async runRoute(route: Route, ex: Exchange, unit: UnitOfWork, depth: number): Promise<void> {
    if (depth > this.depthLimit)
      throw new CamelError(`Maximum route depth ${this.depthLimit} exceeded in ${route.id}`);
    const previous = ex.properties.CamelRouteId;
    ex.properties.CamelRouteId = route.id;
    ex.properties.CamelFromRouteId ??= route.id;
    route.stats.received++;
    route.stats.inFlight++;
    try {
      await runSteps(route.steps, ex, this.runtime(route, unit, depth));
      route.stats.completed++;
    } catch (error) {
      route.stats.failed++;
      ex.exception = unwrap(error);
      throw ex.exception;
    } finally {
      for (const callback of route.completions) {
        try {
          await callback(ex);
        } catch (error) {
          this.report(asError(error), ex);
        }
      }
      route.stats.inFlight--;
      if (previous !== undefined) ex.properties.CamelRouteId = previous;
    }
  }

  async send(target: Destination, ex: Exchange): Promise<void> {
    if (this.state !== 'started') throw new CamelError('Start the context before sending messages');
    await this.track(() => this.withUnit(ex, (unit) => this.dispatch(address(target), ex, unit, 0)));
  }
}
