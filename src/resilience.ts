import { setTimeout as sleep } from 'node:timers/promises';
import { asError, CamelError, type Awaitable, type Exchange } from './exchange.js';
import type { Step } from './pipeline.js';
import { checkNumber } from './uri.js';

export class ThrottledError extends CamelError {
  override name = 'ThrottledError';
}
export class CircuitOpenError extends CamelError {
  override name = 'CircuitOpenError';
}

export interface ThrottleOptions {
  timePeriodMillis?: number;
  rejectExecution?: boolean;
}

/** A rolling window. Admission is synchronous between observing and recording a free slot. */
export function throttleStep(maximum: number, options: ThrottleOptions): Step {
  checkNumber('maximum', maximum, 1);
  const period = checkNumber('timePeriodMillis', options.timePeriodMillis ?? 1000, 1);
  const admissions: number[] = [];
  let oldest = 0;
  return {
    name: 'throttle',
    async run(ex) {
      for (;;) {
        ex.signal.throwIfAborted();
        const now = performance.now();
        if (admissions.length < maximum) {
          admissions.push(now);
          return;
        }
        const wait = admissions[oldest]! + period - now;
        if (wait <= 0) {
          admissions[oldest] = now;
          oldest = (oldest + 1) % maximum;
          return;
        }
        if (options.rejectExecution) throw new ThrottledError(`Exceeded ${maximum} messages in ${period}ms`);
        await sleep(Math.ceil(wait), undefined, { signal: ex.signal });
      }
    },
    close() {
      admissions.length = 0;
      oldest = 0;
    },
  };
}

export type LoadBalancer = 'roundRobin' | 'failover';

export function loadBalanceStep(targets: string[], policy: LoadBalancer): Step {
  if (!targets.length) throw new CamelError('Provide at least one load balancing destination');
  let cursor = 0;
  return {
    name: 'loadBalance',
    targets,
    async run(ex, rt) {
      if (policy === 'roundRobin') {
        const target = targets[cursor]!;
        cursor = (cursor + 1) % targets.length;
        await rt.send(target, ex);
        return;
      }
      const errors: Error[] = [];
      for (const target of targets) {
        const child = ex.copy();
        try {
          await rt.sendIsolated(target, child);
          ex.replaceMessage(child);
          if (child.routeStopped) ex.stop();
          return;
        } catch (error) {
          ex.signal.throwIfAborted();
          errors.push(asError(error));
        }
      }
      throw new AggregateError(errors, 'All failover destinations failed');
    },
    close() {
      cursor = 0;
    },
  };
}

export interface CircuitBreakerOptions<T, R> {
  failureThreshold?: number;
  resetTimeout?: number;
  fallback?: (body: T, error: Error, exchange: Exchange<T>) => Awaitable<R>;
}

export function circuitBreakerStep<T, R>(uri: string, options: CircuitBreakerOptions<T, R>): Step {
  const threshold = checkNumber('failureThreshold', options.failureThreshold ?? 5, 1);
  const timeout = checkNumber('resetTimeout', options.resetTimeout ?? 30_000);
  let state: 'CLOSED' | 'OPEN' | 'HALF_OPEN' = 'CLOSED';
  let failures = 0;
  let retryAt = 0;
  let generation = 0;

  function close() {
    generation++;
    failures = 0;
    state = 'CLOSED';
  }
  function open() {
    generation++;
    retryAt = performance.now() + timeout;
    state = 'OPEN';
  }

  return {
    name: 'circuitBreaker',
    targets: [uri],
    close,
    async run(ex, rt) {
      let rejected = state !== 'CLOSED';
      if (state === 'OPEN' && performance.now() >= retryAt) {
        state = 'HALF_OPEN';
        rejected = false;
      }
      // A late result from the preceding closed period cannot decide a new probe.
      const attempt = generation;
      const props = ex.properties;
      props.CamelResponseSuccessfulExecution = false;
      props.CamelResponseShortCircuited = rejected;
      props.CamelResponseFromFallback = false;
      try {
        if (rejected) throw new CircuitOpenError(`Circuit open for ${uri}`);
        const child = ex.copy();
        await rt.sendIsolated(uri, child);
        if (generation === attempt) {
          if (state === 'HALF_OPEN') close();
          else failures = 0;
        }
        ex.replaceMessage(child);
        if (child.routeStopped) ex.stop();
        props.CamelResponseSuccessfulExecution = true;
      } catch (cause) {
        if (!rejected && generation === attempt) {
          if (ex.signal.aborted) {
            if (state === 'HALF_OPEN') open();
          } else if (state === 'HALF_OPEN' || ++failures >= threshold) open();
        }
        ex.signal.throwIfAborted();
        if (!options.fallback) throw cause;
        props.CamelResponseFromFallback = true;
        ex.body = await options.fallback(ex.body as T, asError(cause), ex as Exchange<T>);
      } finally {
        props.CamelResponseState = state;
      }
    },
  };
}
