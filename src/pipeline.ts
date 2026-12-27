import { setTimeout as sleep } from 'node:timers/promises';
import { asError, CamelError, Exchange, type Awaitable, type Processor } from './exchange.js';
import { checkNumber } from './uri.js';

export interface ErrorPolicy {
  maximumRedeliveries?: number;
  redeliveryDelay?: number;
  backOffMultiplier?: number;
  maximumRedeliveryDelay?: number;
  deadLetterUri?: string;
  useOriginalMessage?: boolean;
  handled?: boolean;
  continued?: boolean;
  onRedelivery?: Processor;
  onException?: (error: Error, exchange: Exchange) => Awaitable<void>;
}

export function deadLetterChannel(
  uri: string,
  options: Omit<ErrorPolicy, 'deadLetterUri'> = {},
): ErrorPolicy {
  return { ...options, deadLetterUri: uri };
}

export function validatePolicy(policy: ErrorPolicy): void {
  checkNumber('maximumRedeliveries', policy.maximumRedeliveries ?? 0);
  checkNumber('redeliveryDelay', policy.redeliveryDelay ?? 0);
  checkNumber('maximumRedeliveryDelay', policy.maximumRedeliveryDelay ?? 60_000);
  const multiplier = policy.backOffMultiplier ?? 1;
  if (!Number.isFinite(multiplier) || multiplier < 1)
    throw new CamelError('backOffMultiplier must be at least 1');
  if (policy.handled && policy.continued) throw new CamelError('Choose handled or continued');
  if (policy.deadLetterUri === '') throw new CamelError('A dead letter endpoint is required');
}

export interface RouteStats {
  received: number;
  inFlight: number;
  completed: number;
  failed: number;
  redelivered: number;
  handled: number;
}

export interface Step {
  name: string;
  run: (ex: Exchange, runtime: Runtime) => Awaitable<void>;
  targets?: string[];
  children?: Step[][];
  close?: () => Awaitable<void>;
}
export interface Route {
  id: string;
  from: string;
  steps: Step[];
  policy?: ErrorPolicy;
  exceptions: { matches: (error: Error) => boolean; policy: ErrorPolicy }[];
  completions: Processor[];
  stats: RouteStats;
}

export function* walk(steps: Step[]): Generator<Step> {
  for (const step of steps) {
    yield step;
    for (const children of step.children ?? []) yield* walk(children);
  }
}

export class UnitOfWork {
  readonly original: Exchange;
  readonly finalizers: Array<(success: boolean) => Awaitable<void>> = [];
  constructor(ex: Exchange) {
    this.original = ex.copy();
  }
  async complete(success: boolean, from = 0): Promise<void> {
    const errors: unknown[] = [];
    for (const callback of this.finalizers.splice(from).reverse()) {
      try {
        await callback(success);
      } catch (e) {
        errors.push(e);
      }
    }
    if (errors.length) throw new AggregateError(errors, 'Exchange completion failed');
  }
}

export interface Runtime {
  readonly route: Route;
  readonly policy: ErrorPolicy;
  readonly unit: UnitOfWork;
  send: (uri: string, ex: Exchange) => Promise<void>;
  sendIsolated: (uri: string, ex: Exchange) => Promise<void>;
  fork: (ex: Exchange, steps: Step[]) => Promise<void>;
  background: (ex: Exchange, task: () => Promise<void>) => void;
  log: (message: string, exchange: Exchange) => void;
}

// Containers already applied their children's policy. Only a new endpoint boundary
// should make a failed nested operation eligible for another route's policy.
export class StepFailure {
  constructor(readonly error: Error) {}
}
export function unwrap(error: unknown): Error {
  return error instanceof StepFailure ? error.error : asError(error);
}

const redeliveryHeaders = ['CamelRedelivered', 'CamelRedeliveryCounter', 'CamelRedeliveryMaxCounter'];
async function runStep(step: Step, ex: Exchange, rt: Runtime): Promise<void> {
  let attempts = 0;
  let policy: ErrorPolicy | undefined;
  const canRetry =
    rt.policy.maximumRedeliveries || rt.route.exceptions.some((rule) => rule.policy.maximumRedeliveries);
  const original = canRetry ? ex.copy() : undefined;
  const checkpoint = rt.unit.finalizers.length;
  for (;;) {
    ex.signal.throwIfAborted();
    try {
      await step.run(ex, rt);
      if (attempts) delete ex.exception;
      return;
    } catch (cause) {
      if (cause instanceof StepFailure) throw cause;
      ex.signal.throwIfAborted();
      const error = asError(cause);
      ex.exception = error;
      ex.properties.CamelExceptionCaught = error;
      ex.properties.CamelFailureRouteId = rt.route.id;
      ex.properties.CamelFailureEndpoint = step.targets?.[0] ?? step.name;
      policy ??= rt.route.exceptions.find((rule) => rule.matches(error))?.policy ?? rt.policy;
      if (policy.deadLetterUri && ex.deadLetterPath?.includes(policy.deadLetterUri))
        throw new StepFailure(error);
      const max = policy.maximumRedeliveries ?? 0;
      if (attempts < max) {
        // A retried direct endpoint must be able to reserve its own idempotency keys again.
        await rt.unit.complete(false, checkpoint);
        const delay = Math.min(
          policy.maximumRedeliveryDelay ?? 60_000,
          (policy.redeliveryDelay ?? 0) * (policy.backOffMultiplier ?? 1) ** attempts,
        );
        if (delay > 0) await sleep(delay, undefined, { signal: ex.signal });
        attempts++;
        rt.route.stats.redelivered++;
        ex.replaceMessage(original!);
        ex.routeStopped = false;
        ex.headers.CamelRedelivered = true;
        ex.headers.CamelRedeliveryCounter = attempts;
        ex.headers.CamelRedeliveryMaxCounter = max;
        delete ex.exception;
        await policy.onRedelivery?.(ex);
        continue;
      }
      if (policy.useOriginalMessage) ex.replaceMessage(rt.unit.original);
      await policy.onException?.(error, ex);
      if (!policy.deadLetterUri && !policy.handled && !policy.continued) throw new StepFailure(error);
      delete ex.exception;
      for (const key of redeliveryHeaders) delete ex.headers[key];
      if (policy.deadLetterUri) {
        const path = ex.deadLetterPath;
        ex.deadLetterPath = [...(path ?? []), policy.deadLetterUri];
        try {
          await rt.send(policy.deadLetterUri, ex);
        } finally {
          ex.deadLetterPath = path;
        }
      }
      rt.route.stats.handled++;
      if (!policy.continued) ex.stop();
      return;
    }
  }
}
export async function runSteps(steps: Step[], ex: Exchange, rt: Runtime): Promise<void> {
  for (const step of steps) {
    if (ex.routeStopped) break;
    await runStep(step, ex, rt);
  }
}
