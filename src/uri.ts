import { CamelError } from './exchange.js';

export type Properties = Readonly<Record<string, string | number | boolean>>;

export function resolveProperties(text: string, properties: Properties): string {
  return text.replace(/\{\{([^{}:]+)(?::([^{}]*))?\}\}/g, (_, name: string, fallback: string | undefined) => {
    if (Object.hasOwn(properties, name)) return String(properties[name]);
    if (fallback !== undefined) return fallback;
    throw new CamelError(`Missing property "{{${name}}}"`);
  });
}

export function checkNumber(name: string, value: number, minimum = 0, max = 2_147_483_647): number {
  if (!Number.isSafeInteger(value) || value < minimum || value > max)
    throw new CamelError(`${name} must be an integer between ${minimum} and ${max}`);
  return value;
}

export class EndpointUri {
  readonly scheme: string;
  readonly path: string;
  readonly params: URLSearchParams;
  readonly key: string;
  constructor(readonly uri: string) {
    const match = /^([a-zA-Z][a-zA-Z0-9+.-]*):([^?]+)(?:\?(.*))?$/s.exec(uri);
    if (!match || uri.trim() !== uri) throw new CamelError(`Invalid endpoint URI "${uri}"`);
    this.scheme = match[1]!.toLowerCase();
    this.path = match[2]!.replace(/^\/\//, '');
    if (!this.path.trim()) throw new CamelError(`Missing path in ${uri}`);
    this.params = new URLSearchParams(match[3]);
    this.key = `${this.scheme}:${this.path}`;
  }
  check(...names: string[]): void {
    const seen = new Set<string>();
    for (const name of this.params.keys()) {
      if (!names.includes(name)) throw new CamelError(`Unknown ${this.scheme} option "${name}"`);
      if (seen.has(name)) throw new CamelError(`Duplicate ${this.scheme} option "${name}"`);
      seen.add(name);
    }
  }
  boolean(name: string, fallback = false): boolean {
    const value = this.params.get(name)?.toLowerCase();
    if (value === undefined) return fallback;
    if (value === 'true' || value === 'false') return value === 'true';
    throw new CamelError(`${name} must be true or false`);
  }
  number(name: string, fallback: number, minimum = 0): number {
    const value = this.params.get(name);
    if (value === null) return fallback;
    if (!/^-?\d+$/.test(value)) throw new CamelError(`${name} must be an integer`);
    return checkNumber(name, Number(value), minimum);
  }
  duration(name: string, fallback: number, minimum = 0): number {
    const value = this.params.get(name);
    if (value === null) return checkNumber(name, fallback, minimum);
    const match = /^(\d+)(ms|s|m|h)$/.exec(value);
    if (!match) return this.number(name, fallback, minimum);
    const scale: Record<string, number> = { ms: 1, s: 1000, m: 60_000, h: 3_600_000 };
    return checkNumber(name, Number(match[1]) * scale[match[2]!]!, minimum);
  }
  oneOf<T extends string>(name: string, values: readonly T[], fallback: T): T {
    const value = this.params.get(name);
    if (value === null) return fallback;
    const result = values.find((v) => v.toLowerCase() === value.toLowerCase());
    if (!result) throw new CamelError(`${name} must be one of ${values.join(', ')}`);
    return result;
  }
}
