import { Exchange, asError } from '../exchange.js';
import type { EndpointUri } from '../uri.js';

export type Consume = (exchange: Exchange) => Promise<void>;
export type Failure = (error: Error, exchange?: Exchange) => void;
export type Stop = () => void | Promise<void>;

/** One poll at a time. Shutdown joins the last poll before returning. */
export function schedule(
  initialDelay: number,
  period: number,
  task: () => Promise<void>,
  report: Failure,
  repeat = 0,
): Stop {
  let stopped = false;
  let current: Promise<void> | undefined;
  let count = 0;
  let timer = setTimeout(tick, Math.max(0, initialDelay));
  function tick() {
    count++;
    current = task()
      .catch((error) => report(asError(error)))
      .finally(() => {
        if (!stopped && (!repeat || count < repeat)) timer = setTimeout(tick, period);
      });
  }
  return async () => {
    stopped = true;
    clearTimeout(timer);
    await current;
  };
}

export function timerOptions(uri: EndpointUri) {
  uri.check('period', 'delay', 'repeatCount', 'includeMetadata');
  return {
    period: uri.duration('period', 1000, 1),
    delay: uri.duration('delay', 1000, -1),
    repeat: uri.number('repeatCount', 0),
    metadata: uri.boolean('includeMetadata', true),
  };
}

export function startTimer(uri: EndpointUri, consume: Consume, report: Failure): Stop {
  const { period, delay, repeat, metadata } = timerOptions(uri);
  let count = 0;
  return schedule(
    delay,
    period,
    async () => {
      const now = new Date();
      const ex = new Exchange(null, { CamelTimerFiredTime: now }, 'InOnly');
      count++;
      if (metadata)
        Object.assign(ex.properties, {
          CamelTimerName: uri.path,
          CamelTimerCounter: count,
          CamelTimerPeriod: period,
          CamelTimerFiredTime: now,
        });
      try {
        await consume(ex);
      } catch (error) {
        report(asError(error), ex);
      }
    },
    report,
    repeat,
  );
}
