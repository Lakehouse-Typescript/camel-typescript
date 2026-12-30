import { CamelError } from './exchange.js';

const raw = (JSON as JSON & { rawJSON(text: string): unknown }).rawJSON;
const decoder = new TextDecoder('utf-8', { fatal: true });

export interface JsonBigIntOptions {
  /** Object field names to treat as integers, including small values and decimal strings. */
  fields?: readonly string[];
}

function declared(key: string, value: unknown, token?: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'string' && /^[+-]?\d+$/.test(value)) return BigInt(value);
  if (typeof value === 'number') {
    if (token && /^-?\d+$/.test(token)) return BigInt(token);
    if (token === undefined && Number.isSafeInteger(value)) return BigInt(value);
  }
  throw new CamelError('Expected an exact integer for JSON field ' + key);
}

/** JSON integer literals beyond the safe number range decode to bigint. */
export function jsonBigInt<T = unknown>(options: JsonBigIntOptions = {}) {
  if (
    options.fields !== undefined &&
    (!Array.isArray(options.fields) || !options.fields.every((key) => typeof key === 'string' && key.length))
  )
    throw new CamelError('JSON integer fields must be nonempty strings');
  const fields = new Set(options.fields);
  return {
    contentType: 'application/json',
    marshal(value: T): string {
      const result = JSON.stringify(value, function (key, item: unknown) {
        if (item == null) return item;
        if (typeof item === 'bigint') return raw(String(item));
        if (fields.has(key) && !Array.isArray(this)) return raw(String(declared(key, item)));
        if (typeof item === 'number' && !Number.isFinite(item))
          throw new CamelError('Non-finite JSON number');
        return item;
      });
      if (result === undefined) throw new CamelError('Body cannot be serialized as JSON');
      return result;
    },
    unmarshal(data: string | Uint8Array): T {
      const text = typeof data === 'string' ? data : decoder.decode(data);
      return JSON.parse(text, function (key, item: unknown, context?: { source?: string }) {
        if (item === null) return item;
        if (fields.has(key) && !Array.isArray(this)) return declared(key, item, context?.source);
        if (typeof item === 'number' && !Number.isSafeInteger(item)) {
          const token = context?.source;
          if (token && /^-?\d+$/.test(token)) return BigInt(token);
          if (!Number.isFinite(item)) throw new CamelError('Non-finite JSON number');
        }
        return item;
      }) as T;
    },
  };
}
