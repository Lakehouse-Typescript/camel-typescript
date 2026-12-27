import { CamelError, Exchange, type Awaitable, type Expression } from './exchange.js';
import { checkNumber } from './uri.js';
import { type Runtime, type Step } from './pipeline.js';

export type AggregationStrategy = (previous: Exchange | undefined, next: Exchange) => Awaitable<Exchange>;
export interface FanOutOptions {
  parallelProcessing?: boolean;
  concurrency?: number;
  stopOnException?: boolean;
  aggregationStrategy?: AggregationStrategy;
}
export interface SplitOptions extends FanOutOptions {
  /** Pull items on demand, with one lookahead to identify the final item. */
  streaming?: boolean;
  /** Set false to dispatch each item immediately, with only CamelSplitIndex. */
  lookahead?: boolean;
  delimiter?: string | false;
}
export function collectBodies(previous: Exchange | undefined, next: Exchange): Exchange {
  if (!previous) return next.copy([next.body]);
  (previous.body as unknown[]).push(next.body);
  return previous;
}

export function splitItems(value: unknown, delimiter: string | false = ','): unknown[] {
  if (value == null) return [];
  if (typeof value === 'string') return delimiter === false ? [value] : value.split(delimiter);
  if (typeof value === 'object' && Symbol.iterator in value) return Array.from(value as Iterable<unknown>);
  return [value];
}

export async function fanOut(
  parent: Exchange,
  items: readonly unknown[],
  kind: 'Split' | 'Multicast',
  invoke: (child: Exchange, index: number) => Promise<void>,
  options: FanOutOptions,
): Promise<void> {
  const concurrency = checkNumber(
    'concurrency',
    options.concurrency ?? (options.parallelProcessing ? 10 : 1),
    1,
  );
  const results: Array<Exchange | undefined> = new Array(items.length);
  const failures = new Map<number, unknown>();
  let cursor = 0;
  async function worker() {
    while (cursor < items.length && !(options.stopOnException && failures.size)) {
      if (parent.signal.aborted || parent.routeStopped) break;
      const i = cursor++;
      const child = parent.copy();
      if (kind === 'Split') child.body = items[i];
      child.properties[`Camel${kind}Index`] = i;
      child.properties[`Camel${kind}Complete`] = i === items.length - 1;
      if (kind === 'Split') child.properties.CamelSplitSize = items.length;
      try {
        await invoke(child, i);
        results[i] = child;
        if (child.routeStopped && options.stopOnException) parent.stop();
      } catch (error) {
        failures.set(i, error);
      }
      if (parent.routeStopped) break;
    }
  }
  await Promise.all(Array.from({ length: Math.min(items.length, concurrency) }, worker));
  parent.signal.throwIfAborted();
  if (failures.size) {
    for (let i = 0; i < items.length; i++) if (failures.has(i)) throw failures.get(i);
  }
  let result: Exchange | undefined;
  for (const child of results) {
    if (!child) continue;
    if (options.aggregationStrategy) result = await options.aggregationStrategy(result, child);
    else if (kind === 'Multicast') result = child;
  }
  if (result) parent.replaceMessage(result);
}

/** Process bounded, independent exchanges. Merge replies in completion order. */
export async function streamSplit(
  parent: Exchange,
  items: AsyncIterable<unknown> | Iterable<unknown>,
  invoke: (ex: Exchange) => Promise<void>,
  options: SplitOptions,
): Promise<void> {
  const concurrency = checkNumber(
    'concurrency',
    options.concurrency ?? (options.parallelProcessing ? 10 : 1),
    1,
  );
  const active = new Set<Promise<void>>();
  let notifySlot: (() => void) | undefined;
  let interrupt: (() => void) | undefined;
  const stopRead = () => interrupt?.();
  let index = 0;
  let previous: unknown;
  let pending = false;
  let failure: { cause: unknown } | undefined;
  let aggregate: Exchange | undefined;
  let merging = Promise.resolve();
  const shouldStop = () =>
    parent.routeStopped || parent.signal.aborted || (failure && options.stopOnException);

  function launch(value: unknown, last?: boolean) {
    const child = parent.copy();
    child.body = value;
    child.properties.CamelSplitIndex = index++;
    if (last === undefined) delete child.properties.CamelSplitComplete;
    else child.properties.CamelSplitComplete = last;
    if (last) child.properties.CamelSplitSize = index;
    else delete child.properties.CamelSplitSize;
    const task = invoke(child)
      .then(async () => {
        if (child.routeStopped && options.stopOnException) parent.stop();
        const merge = options.aggregationStrategy;
        if (merge) {
          merging = merging.then(async () => {
            aggregate = await merge(aggregate, child);
          });
          await merging;
        }
      })
      .catch((cause) => {
        failure ??= { cause };
      })
      .finally(() => {
        active.delete(task);
        notifySlot?.();
        if (shouldStop()) stopRead();
      });
    active.add(task);
  }
  const asyncSource = Symbol.asyncIterator in items;
  const iterator = asyncSource ? items[Symbol.asyncIterator]() : items[Symbol.iterator]();
  const stopped = Symbol('stopped');
  let exhausted = false;
  let interrupted = false;
  // Keep a single wake-up per asynchronous read. A live producer can be idle indefinitely.
  function waitFor<T>(value: T | PromiseLike<T>) {
    return new Promise<T | typeof stopped>((resolve, reject) => {
      interrupt = () => resolve(stopped);
      Promise.resolve(value).then(resolve, reject);
      if (shouldStop()) interrupt();
    });
  }
  parent.signal.addEventListener('abort', stopRead, { once: true });
  try {
    while (!shouldStop()) {
      const next = iterator.next();
      const item = asyncSource ? await waitFor(next) : (next as IteratorResult<unknown>);
      interrupt = undefined;
      if (item === stopped) {
        interrupted = true;
        break;
      }
      if (!item || typeof item !== 'object') throw new TypeError('Expected an iterator result');
      if (item.done) {
        exhausted = true;
        break;
      }
      if (shouldStop()) break;
      // for-await unwraps promises yielded by synchronous iterators.
      let value = item.value;
      if (!asyncSource && value != null && (typeof value === 'object' || typeof value === 'function')) {
        value = await waitFor(value);
        interrupt = undefined;
        if (value === stopped || shouldStop()) break;
      }
      if (options.lookahead === false) launch(value);
      else {
        if (pending) launch(previous, false);
        previous = value;
        pending = true;
      }
      // Racing the entire set for each slot retains a callback per item on a slow worker.
      if (active.size >= concurrency) {
        await new Promise<void>((resolve) => {
          notifySlot = resolve;
        });
        notifySlot = undefined;
      }
    }
    if (pending && !shouldStop()) launch(previous, true);
  } finally {
    parent.signal.removeEventListener('abort', stopRead);
    try {
      if (!exhausted) {
        const closed = iterator.return?.();
        // Async generators queue return behind a pending read. Request cleanup and let
        // the producer finish it when that read settles, preserving the original error.
        if (interrupted) void Promise.resolve(closed).catch(() => {});
        else await closed;
      }
    } finally {
      await Promise.all(active);
    }
  }
  parent.signal.throwIfAborted();
  if (failure) throw failure.cause;
  if (aggregate) parent.replaceMessage(aggregate);
}

export interface AggregateOptions {
  completionSize?: number;
  completionTimeout?: number;
  maxGroups?: number;
  forceCompletionOnStop?: boolean;
  aggregationStrategy?: (previous: Exchange | undefined, next: Exchange) => Exchange;
}

interface Group {
  count: number;
  exchange: Exchange;
  runtime: Runtime;
  timer?: NodeJS.Timeout;
}

export function aggregateStep<T>(
  key: Expression<T, unknown>,
  options: AggregateOptions,
  children: Step[],
): Step {
  const size =
    options.completionSize === undefined
      ? Infinity
      : checkNumber('completionSize', options.completionSize, 1);
  const timeout =
    options.completionTimeout === undefined
      ? 0
      : checkNumber('completionTimeout', options.completionTimeout, 1);
  if (!timeout && !Number.isFinite(size))
    throw new CamelError('Aggregate requires completionSize or completionTimeout');
  const limit = checkNumber('maxGroups', options.maxGroups ?? 1000, 1);
  const groups = new Map<string, Group>();
  const strategy = options.aggregationStrategy ?? collectBodies;
  async function flush(id: string, reason: string) {
    const group = groups.get(id);
    if (!group) return;
    groups.delete(id);
    clearTimeout(group.timer);
    group.exchange.properties.CamelAggregatedCompletedBy = reason;
    await group.runtime.fork(group.exchange, children);
  }
  return {
    name: 'aggregate',
    children: [children],
    async run(ex, rt) {
      const value = await key(ex as Exchange<T>);
      if (value == null) throw new CamelError('Missing aggregation key');
      const id = String(value);
      const prev = groups.get(id);
      if (!prev && groups.size >= limit) throw new CamelError('Maximum aggregate groups reached');
      const next = ex.copy();
      const exchange = strategy(prev?.exchange, next);
      if (!(exchange instanceof Exchange))
        throw new CamelError('Aggregation strategy must return an exchange');
      clearTimeout(prev?.timer);
      const count = (prev?.count ?? 0) + 1;
      exchange.properties.CamelAggregatedSize = count;
      exchange.properties.CamelAggregatedCorrelationKey = id;
      const group: Group = { count, exchange, runtime: rt };
      groups.set(id, group);
      if (count >= size) await flush(id, 'size');
      else if (timeout)
        group.timer = setTimeout(() => rt.background(exchange, () => flush(id, 'timeout')), timeout);
    },
    async close() {
      const pending = [];
      for (const [id, group] of groups) {
        clearTimeout(group.timer);
        if (options.forceCompletionOnStop) pending.push(flush(id, 'force'));
      }
      groups.clear();
      await Promise.all(pending);
    },
  };
}
