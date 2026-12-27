import { CamelError, Exchange, textBody } from './exchange.js';

type Reader<R = unknown> = (exchange: Exchange) => R;
export const body =
  <T = unknown>() =>
  (exchange: Exchange<T>) =>
    exchange.body;
export const header =
  <T = unknown>(name: string): Reader<T | undefined> =>
  (ex) =>
    ex.getHeader<T>(name);
export const exchangeProperty =
  <T = unknown>(name: string): Reader<T | undefined> =>
  (ex) =>
    ex.getProperty<T>(name);
export const constant =
  <T>(value: T): Reader<T> =>
  () =>
    value;

function readPath(value: unknown, parts: readonly string[]): unknown {
  for (const key of parts) {
    if (value == null || !Object.hasOwn(Object(value), key)) return undefined;
    value = (value as Record<string, unknown>)[key];
  }
  return value;
}

function variable(token: string): Reader {
  const key = token.trim();
  switch (key) {
    case 'body':
    case 'in.body':
      return body();
    case 'headers':
    case 'in.headers':
      return (ex) => ({ ...ex.headers });
    case 'exchangeId':
      return (ex) => ex.id;
    case 'routeId':
      return exchangeProperty('CamelRouteId');
    case 'exception.message':
      return (ex) =>
        ex.exception?.message ?? (ex.properties.CamelExceptionCaught as Error | undefined)?.message;
    case 'file:name':
      return header('CamelFileName');
    case 'file:onlyname':
      return header('CamelFileNameOnly');
    case 'file:name.noext':
      return (ex) => String(ex.headers.CamelFileName ?? '').replace(/\.[^.]+$/, '');
    case 'file:ext':
      return (ex) => /\.([^.]+)$/.exec(String(ex.headers.CamelFileName ?? ''))?.[1];
  }
  const match = /^(?:(?:in\.)?headers?|exchangeProperty)(?:\.([^\s]+)|\[(['"]?)(.+?)\2\])$/.exec(key);
  if (match) {
    const name = match[1] ?? match[3]!;
    return key.startsWith('exchangeProperty') ? exchangeProperty(name) : header(name);
  }
  if (/^(?:in\.)?body(?:\.[\w$-]+|\[(?:\d+|'[^']+'|"[^"]+")\])+$/.test(key)) {
    const parts = Array.from(key.matchAll(/\.([\w$-]+)|\[['"]?([^'"\]]+)['"]?\]/g), (m) => m[1] ?? m[2]!);
    if (key.startsWith('in.')) parts.shift();
    return (ex) => readPath(ex.body, parts);
  }
  throw new CamelError(`Unsupported Simple expression "${key}"`);
}

/** Interpolate Simple variables as text, preserving the value type of a lone variable. */
export function template(source: string): Reader {
  const parts: Array<string | Reader> = [];
  let offset = 0;
  for (const match of source.matchAll(/\$\{([^{}]*)\}/g)) {
    const prefix = source.slice(offset, match.index);
    if (prefix.includes('${')) throw new CamelError('Unclosed Simple variable');
    if (prefix) parts.push(prefix);
    parts.push(variable(match[1]!));
    offset = match.index + match[0].length;
  }
  const suffix = source.slice(offset);
  if (suffix.includes('${')) throw new CamelError('Unclosed Simple variable');
  if (suffix) parts.push(suffix);
  if (parts.length === 1 && typeof parts[0] === 'function') return parts[0];
  return (ex) => parts.map((part) => (typeof part === 'string' ? part : textBody(part(ex)))).join('');
}

function literal(source: string): Reader {
  if (source.startsWith('${')) return template(source);
  if (source === 'null') return constant(null);
  if (source === 'true' || source === 'false') return constant(source === 'true');
  if (/^-?\d+(?:\.\d+)?$/.test(source)) return constant(Number(source));
  if (source.startsWith('"') || source.startsWith("'")) {
    if (source.length < 2 || source.at(-1) !== source[0])
      throw new CamelError('Unclosed string in Simple expression');
    return template(source.slice(1, -1).replace(/\\(['"\\])/g, '$1'));
  }
  return constant(source);
}

function compare(left: unknown, op: string, right: unknown): boolean {
  const a = textBody(left),
    b = textBody(right);
  switch (op) {
    case '==':
    case '!=':
    case '=~':
    case '!~': {
      const equal =
        left == null || right == null
          ? left == null && right == null
          : op.endsWith('~')
            ? a.toLowerCase() === b.toLowerCase()
            : typeof left === 'number'
              ? left === Number(right)
              : a === b;
      return op.startsWith('!') ? !equal : equal;
    }
    case 'contains':
    case '!contains': {
      const found = Array.isArray(left) ? left.includes(right) : a.includes(b);
      return op === 'contains' ? found : !found;
    }
    case 'startsWith':
      return a.startsWith(b);
    case 'endsWith':
      return a.endsWith(b);
    case 'in':
    case '!in': {
      const found = Array.isArray(right)
        ? right.includes(left)
        : b
            .split(',')
            .map((x) => x.trim())
            .includes(a);
      return op === 'in' ? found : !found;
    }
    case 'regex':
    case '!regex':
      return new RegExp(`^(?:${b})$`).test(a) === (op === 'regex');
    default: {
      if (left == null || right == null) return false;
      const x = typeof left === 'number' ? left : a;
      const y = typeof left === 'number' ? Number(right) : b;
      switch (op) {
        case '>':
          return x > y;
        case '>=':
          return x >= y;
        case '<':
          return x < y;
        case '<=':
          return x <= y;
        default:
          throw new CamelError(`Unknown Simple operator ${op}`);
      }
    }
  }
}

// Split only at logical operators outside string literals and variable references.
function splitLogical(source: string, delimiter: string): string[] {
  let quote = '',
    start = 0;
  const parts: string[] = [];
  for (let i = 0; i < source.length; i++) {
    const c = source[i]!;
    if (quote) {
      if (c === '\\') i++;
      else if (c === quote) quote = '';
    } else if (c === "'" || c === '"') quote = c;
    else if (source.startsWith('${', i)) {
      i = source.indexOf('}', i + 2);
      if (i < 0) throw new CamelError('Unclosed Simple variable');
    } else if (source.startsWith(delimiter, i)) {
      parts.push(source.slice(start, i).trim());
      start = i + delimiter.length;
      i = start - 1;
    }
  }
  parts.push(source.slice(start).trim());
  return parts;
}

const comparison =
  /^(\$\{[^}]+\})\s+(==|!=|>=|<=|>|<|=~|!~|!?contains|!?in|startsWith|endsWith|!?regex)\s+(.+)$/s;

export function simplePredicate(source: string): Reader<boolean> {
  const terms = splitLogical(source.trim(), '||').map((group) =>
    splitLogical(group, '&&').map((part) => {
      const match = comparison.exec(part);
      if (match) {
        const left = template(match[1]!),
          right = literal(match[3]!);
        return (ex: Exchange) => compare(left(ex), match[2]!, right(ex));
      }
      if (!/^(?:true|false|\$\{[^}]+\})$/.test(part))
        throw new CamelError(`Invalid Simple predicate "${part}"`);
      const read = literal(part);
      return (ex: Exchange) => {
        const value = read(ex);
        return typeof value === 'string' ? value.toLowerCase() === 'true' : Boolean(value);
      };
    }),
  );
  return (ex) => terms.some((group) => group.every((test) => test(ex)));
}

/** Compile once at route creation. Expressions resolve data paths and never evaluate JavaScript. */
export function simple<R = unknown>(source: string): Reader<R> {
  return (comparison.test(source.trim()) ? simplePredicate(source) : template(source)) as Reader<R>;
}

export function tokenize(delimiter: string | RegExp, skipEmpty = false): Reader<string[]> {
  return (ex) => {
    const parts = textBody(ex.body).split(delimiter);
    return skipEmpty ? parts.filter(Boolean) : parts;
  };
}
