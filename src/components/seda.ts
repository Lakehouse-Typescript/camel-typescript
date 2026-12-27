import { asError, CamelError, Exchange, QueueFullError, TimeoutError } from '../exchange.js';
import type { EndpointUri } from '../uri.js';

interface Job {
  ex: Exchange;
  resolve?: () => void;
  reject?: (error: Error) => void;
}

export function producerOptions(uri: EndpointUri) {
  uri.check(
    'size',
    'waitForTaskToComplete',
    'timeout',
    'blockWhenFull',
    'discardWhenFull',
    'offerTimeout',
    'discardIfNoConsumers',
    'failIfNoConsumers',
  );
  const block = uri.boolean('blockWhenFull');
  const discard = uri.boolean('discardWhenFull');
  const missing = uri.boolean('discardIfNoConsumers');
  const fail = uri.boolean('failIfNoConsumers');
  if (block && discard) throw new CamelError('Choose blockWhenFull or discardWhenFull');
  if (missing && fail) throw new CamelError('Choose discardIfNoConsumers or failIfNoConsumers');
  return {
    block,
    discard,
    missing,
    size: uri.params.has('size') ? uri.number('size', 1000, 1) : undefined,
    mode: uri.oneOf('waitForTaskToComplete', ['Always', 'Never', 'IfReplyExpected'], 'IfReplyExpected'),
    timeout: uri.duration('timeout', 30_000, -1),
    offerTimeout: uri.duration('offerTimeout', 0, -1),
  };
}

export function consumerOptions(uri: EndpointUri) {
  uri.check('size', 'concurrentConsumers');
  return { size: uri.number('size', 1000, 1), concurrent: uri.number('concurrentConsumers', 1, 1) };
}

export class SedaQueue {
  private readonly queue = new Set<Job>();
  // A live iterator follows new arrivals. Advance it only while a queued job exists.
  private readonly jobs = this.queue.values();
  private readonly blocked = new Set<() => void>();
  private running = 0;
  private readonly options: ReturnType<typeof consumerOptions>;

  constructor(
    uri: EndpointUri,
    private readonly consume: (ex: Exchange) => Promise<void>,
    private readonly background: (ex: Exchange, operation: () => Promise<void>) => void,
  ) {
    this.options = consumerOptions(uri);
  }
  get depth(): number {
    return this.queue.size;
  }

  private offer(ex: Exchange, timeout: number, key: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timer);
        this.blocked.delete(free);
        ex.signal.removeEventListener('abort', aborted);
      };
      const free = () => {
        cleanup();
        resolve();
      };
      const aborted = () => {
        cleanup();
        reject(ex.signal.reason);
      };
      const timer =
        timeout > 0
          ? setTimeout(() => {
              cleanup();
              reject(new TimeoutError(`${key} timed out waiting for queue space`));
            }, timeout)
          : undefined;
      ex.signal.addEventListener('abort', aborted, { once: true });
      this.blocked.add(free);
    });
  }
  private pump(): void {
    while (this.running < this.options.concurrent && this.queue.size) {
      const job = this.jobs.next().value!;
      this.queue.delete(job);
      this.running++;
      this.blocked.values().next().value?.();
      this.background(job.ex, async () => {
        try {
          await this.consume(job.ex);
          job.resolve?.();
        } catch (error) {
          if (!job.reject) throw error;
          job.reject(asError(error));
        } finally {
          this.running--;
          this.pump();
        }
      });
    }
  }
  async enqueue(uri: EndpointUri, ex: Exchange, options: ReturnType<typeof producerOptions>): Promise<void> {
    const { block, discard, size, mode, timeout, offerTimeout } = options;
    if (size !== undefined && size !== this.options.size)
      throw new CamelError(`Queue size mismatch on ${uri.key}`);
    const deadline = Date.now() + offerTimeout;
    while (this.queue.size >= this.options.size) {
      ex.signal.throwIfAborted();
      if (discard) return;
      if (!block) throw new QueueFullError(`${uri.key} queue is full`);
      if (offerTimeout > 0 && Date.now() >= deadline) throw new TimeoutError(`${uri.key} offer timed out`);
      await this.offer(ex, offerTimeout > 0 ? Math.max(deadline - Date.now(), 1) : 0, uri.key);
      // Cancellation can arrive after a slot opens but before this continuation runs.
      if (ex.signal.aborted && this.queue.size < this.options.size) this.blocked.values().next().value?.();
    }
    ex.signal.throwIfAborted();
    const job: Job = { ex: ex.copy() };
    if (mode === 'Never' || (mode === 'IfReplyExpected' && ex.pattern === 'InOnly')) {
      this.queue.add(job);
      this.pump();
      return;
    }
    await new Promise<void>((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timer);
        ex.signal.removeEventListener('abort', aborted);
      };
      const cancel = (error: unknown) => {
        cleanup();
        if (this.queue.delete(job)) {
          this.blocked.values().next().value?.();
        }
        reject(error);
      };
      const aborted = () => cancel(ex.signal.reason);
      const timer =
        timeout > 0
          ? setTimeout(
              () => cancel(new TimeoutError(`${uri.key} reply timed out after ${timeout}ms`)),
              timeout,
            )
          : undefined;
      ex.signal.addEventListener('abort', aborted, { once: true });
      job.resolve = () => {
        cleanup();
        resolve();
      };
      job.reject = (error) => {
        cleanup();
        reject(error);
      };
      this.queue.add(job);
      this.pump();
    });
    ex.replaceMessage(job.ex);
  }
}
