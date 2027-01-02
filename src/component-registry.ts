import type { Exchange, Awaitable } from './exchange.js';
import type { EndpointUri } from './uri.js';
import type { Consume, Failure, Stop } from './components/sources.js';

export interface Component {
  validate?: (uri: EndpointUri, role: 'producer' | 'consumer') => void;
  produce?: (uri: EndpointUri, exchange: Exchange) => Awaitable<void>;
  start?: (uri: EndpointUri, consume: Consume, report: Failure) => Awaitable<Stop>;
}

export const builtins = new Set([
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
