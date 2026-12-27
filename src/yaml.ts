import { parseAllDocuments } from 'yaml';
import { CamelContext, type ContextOptions } from './context.js';
import { CamelError, type Exchange, type Expression, type Predicate } from './exchange.js';
import { constant, header, exchangeProperty, simple, simplePredicate, tokenize } from './expressions.js';
import type { Steps } from './builder.js';
import type { FanOutOptions } from './patterns.js';

type Obj = Record<string, unknown>;
type Reader = Expression<unknown, unknown>;
function object(value: unknown): Obj {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new CamelError('Expected a mapping');
  return value as Obj;
}
function list(value: unknown): unknown[] {
  if (!Array.isArray(value)) throw new CamelError('Expected a list');
  return value;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || !value.trim()) throw new CamelError('Expected a nonempty string');
  return value;
}
function boolean(value: unknown): boolean {
  if (typeof value !== 'boolean') throw new CamelError('Expected a boolean');
  return value;
}
function fields(data: Obj, ...allowed: string[]) {
  for (const name of Object.keys(data)) {
    if (!allowed.includes(name)) throw new CamelError(`Unknown field "${name}"`);
  }
}
function single(value: unknown): [string, unknown] {
  const entries = Object.entries(object(value));
  if (entries.length !== 1) throw new CamelError('Expected exactly one operation');
  return entries[0]!;
}
function scalar(value: unknown): string {
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  return text(value);
}
function url(ctx: CamelContext, value: unknown, from = false): string {
  if (typeof value === 'string') return text(value);
  const data = object(value);
  fields(data, 'uri', 'parameters', ...(from ? ['steps', 'id'] : []));
  const uri = ctx.resolvePropertyPlaceholders(text(data.uri));
  if (data.parameters === undefined) return uri;
  const params = new URLSearchParams();
  for (const [k, v] of Object.entries(object(data.parameters)))
    params.set(k, ctx.resolvePropertyPlaceholders(scalar(v)));
  return uri + (uri.includes('?') ? '&' : '?') + params.toString();
}
function expression(source: unknown, predicate?: false): Reader;
function expression(source: unknown, predicate: true): Predicate;
function expression(source: unknown, predicate = false): Reader {
  const [kind, value] = single(source);
  const raw =
    value !== null && typeof value === 'object' && !Array.isArray(value) && Object.hasOwn(value, 'expression')
      ? object(value).expression
      : value;
  switch (kind) {
    case 'simple':
      return predicate ? simplePredicate(text(raw)) : simple(text(raw));
    case 'constant':
      if (predicate) return constant(boolean(raw));
      return constant(raw);
    case 'header':
    case 'exchangeProperty': {
      const read = kind === 'header' ? header(text(raw)) : exchangeProperty(text(raw));
      if (!predicate) return read;
      return (ex: Exchange) => {
        const value = read(ex);
        return typeof value === 'string' ? value.toLowerCase() === 'true' : Boolean(value);
      };
    }
    case 'tokenize': {
      if (predicate) throw new CamelError('Expected a predicate');
      if (typeof raw === 'string') return tokenize(text(raw));
      const data = object(raw);
      fields(data, 'token', 'skipEmpty');
      return tokenize(text(data.token), boolean(data.skipEmpty ?? false));
    }
    default:
      throw new CamelError(`Unsupported expression "${kind}"`);
  }
}
function unpack(data: Obj, ...other: string[]): Obj {
  const allowed = ['expression', 'simple', 'constant', 'header', 'exchangeProperty', 'tokenize'];
  fields(data, ...allowed, ...other);
  const entries = Object.entries(data).filter(([key]) => allowed.includes(key));
  if (entries.length !== 1) throw new CamelError('Expected one expression');
  return data.expression !== undefined ? object(data.expression) : Object.fromEntries(entries);
}
function options(data: Obj): FanOutOptions {
  return {
    parallelProcessing: boolean(data.parallelProcessing ?? false),
    stopOnException: boolean(data.stopOnException ?? false),
  };
}
function configure(ctx: CamelContext, steps: Steps, source: unknown) {
  for (const [i, step] of list(source).entries()) {
    const [op, value] = single(step);
    try {
      switch (op) {
        case 'to':
          steps.to(url(ctx, value));
          break;
        case 'toD':
          steps.toD(url(ctx, value));
          break;
        case 'wireTap':
          steps.wireTap(url(ctx, value));
          break;
        case 'setBody':
        case 'transform':
          steps.setBody(expression(unpack(object(value))));
          break;
        case 'setProperty':
        case 'setHeader': {
          const data = object(value);
          steps[op](text(data.name), expression(unpack(data, 'name')));
          break;
        }
        case 'removeHeader':
        case 'removeProperty':
        case 'removeHeaders':
        case 'log': {
          const field = op === 'log' ? 'message' : op === 'removeHeaders' ? 'pattern' : 'name';
          if (typeof value !== 'string') fields(object(value), field);
          steps[op](text(typeof value === 'string' ? value : object(value)[field]));
          break;
        }
        case 'stop':
          if (value !== null) fields(object(value));
          steps.stop();
          break;
        case 'validate':
          steps.validate(expression(unpack(object(value)), true));
          break;
        case 'filter': {
          const data = object(value);
          steps.filter(expression(unpack(data, 'steps'), true), (s) => configure(ctx, s, data.steps));
          break;
        }
        case 'choice': {
          const data = object(value);
          fields(data, 'when', 'otherwise');
          steps.choice((c) => {
            for (const item of list(data.when)) {
              const condition = object(item);
              c.when(expression(unpack(condition, 'steps'), true), (s) => configure(ctx, s, condition.steps));
            }
            if (data.otherwise !== undefined) {
              const fallback = object(data.otherwise);
              fields(fallback, 'steps');
              c.otherwise((s) => configure(ctx, s, fallback.steps));
            }
          });
          break;
        }
        case 'loop':
        case 'delay': {
          const data = object(value);
          const read = expression(unpack(data, ...(op === 'loop' ? ['steps'] : [])));
          const count = async (ex: Exchange) => Number(await read(ex));
          if (op === 'loop') steps.loop(count, (s) => configure(ctx, s, data.steps));
          else steps.delay(count);
          break;
        }
        case 'split': {
          const data = object(value);
          const read = expression(
            unpack(
              data,
              'steps',
              'parallelProcessing',
              'stopOnException',
              'delimiter',
              'streaming',
              'lookahead',
            ),
          );
          const delimiter = data.delimiter === false ? false : text(data.delimiter ?? ',');
          steps.split(read as Expression<unknown, Iterable<unknown>>, (s) => configure(ctx, s, data.steps), {
            ...options(data),
            delimiter,
            streaming: boolean(data.streaming ?? false),
            lookahead: boolean(data.lookahead ?? true),
          });
          break;
        }
        case 'multicast': {
          const data = object(value);
          fields(data, 'steps', 'parallelProcessing', 'stopOnException');
          const targets = list(data.steps).map((item) => {
            const [operation, target] = single(item);
            if (operation !== 'to') throw new CamelError('Multicast requires to steps');
            return url(ctx, target);
          });
          steps.multicast(targets, options(data));
          break;
        }
        case 'recipientList': {
          const data = object(value);
          const read = expression(unpack(data, 'parallelProcessing', 'stopOnException'));
          steps.recipientList(async (ex) => {
            const result = await read(ex);
            return Array.isArray(result) ? result.map((v) => text(v)) : text(result);
          }, options(data));
          break;
        }
        case 'idempotentConsumer': {
          const data = object(value);
          const key = expression(unpack(data, 'skipDuplicate', 'removeOnFailure'));
          steps.idempotentConsumer(key, {
            skipDuplicate: boolean(data.skipDuplicate ?? true),
            removeOnFailure: boolean(data.removeOnFailure ?? true),
          });
          break;
        }
        case 'marshal':
        case 'unmarshal': {
          const [format, config] = single(value);
          if (format !== 'json') throw new CamelError('Expected json data format');
          if (config != null) fields(object(config));
          if (op === 'marshal') steps.marshal('json');
          else steps.unmarshal('json');
          break;
        }
        case 'convertBodyTo': {
          const data = object(value);
          fields(data, 'type');
          const type = text(data.type)
            .toLowerCase()
            .replace(/^java\.lang\./, '');
          if (type === 'integer' || type === 'long' || type === 'double') steps.convertBodyTo('number');
          else if (type === 'string' || type === 'boolean' || type === 'number' || type === 'buffer')
            steps.convertBodyTo(type);
          else throw new CamelError(`Unsupported body type "${type}"`);
          break;
        }
        default:
          throw new CamelError(`Unsupported step "${op}"`);
      }
    } catch (cause) {
      throw new CamelError(`Step ${i + 1} (${op}) — ${(cause as Error).message}`, { cause });
    }
  }
}

/** Load a trusted YAML stream into a new, stopped context. Configure beans and components before start. */
export function loadYaml(source: string, options: ContextOptions = {}): CamelContext {
  const ctx = new CamelContext(options);
  let count = 0;
  for (const document of parseAllDocuments(source)) {
    if (document.errors.length) throw document.errors[0];
    if (document.warnings.length) throw document.warnings[0];
    const data: unknown = document.toJS({ maxAliasCount: 0 });
    for (const route of Array.isArray(data) ? data : [data]) {
      count++;
      try {
        const [root, config] = single(route);
        if (root !== 'from' && root !== 'route') throw new CamelError(`Unknown route element "${root}"`);
        const fieldsOfRoute = object(config);
        if (root === 'route') fields(fieldsOfRoute, 'id', 'from');
        const from = root === 'route' ? object(fieldsOfRoute.from) : fieldsOfRoute;
        const builder = ctx.from(url(ctx, from, true));
        const id = fieldsOfRoute.id ?? from.id;
        if (id !== undefined) builder.routeId(text(id));
        configure(ctx, builder, from.steps ?? []);
      } catch (cause) {
        throw new CamelError(`Route ${count} — ${(cause as Error).message}`, { cause });
      }
    }
  }
  if (!count) throw new CamelError('Expected at least one YAML route');
  return ctx;
}
