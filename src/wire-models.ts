/** A value representable in JSON. */
export type JSONValue = null | boolean | number | string | JSONValue[] | { [key: string]: JSONValue }

/** Converts between the exact JSON text on the wire and an application value. */
export interface JSONHandler<T> {
  decode(json: string): T
  encode(value: T): string
}

/** Handlers keyed by the fully qualified Go type name. */
export type JSONHandlers = Readonly<Record<string, JSONHandler<unknown>>>

/** A present JSON value whose application handler returned null or undefined. */
export class JSONPresent<T extends null | undefined> {
  constructor(readonly value: T) {}
}

type WrapUndefined<T> = T extends undefined ? JSONPresent<T> : T
type WrapNullish<T> = T extends null | undefined ? JSONPresent<T> : T

/** The selected application type, or the default parsed JSON value. */
export type JSONType<H extends JSONHandlers, Key extends string> = Key extends keyof H
  ? WrapUndefined<ReturnType<H[Key]['decode']>>
  : JSONValue

/** An explicit JSON null inside a present Go pointer to a JSON-coded value. */
export const JSONNull: unique symbol = Symbol('Seagull JSON null')

/** A nil pointer is null. Handler-produced nullish values use JSONPresent. */
export type JSONPointer<H extends JSONHandlers, Key extends string> =
  | (Key extends keyof H ? WrapNullish<ReturnType<H[Key]['decode']>> : JSONValue)
  | typeof JSONNull | null

export type CheckedJSONHandlers<H extends JSONHandlers> = {
  [Key in keyof H]: { encode: (value: ReturnType<H[Key]['decode']>) => string }
}

type WireType = null | string | readonly ['ptr' | 'list' | 'map', number] | { readonly [field: string]: number }

/** @internal Wire conversions emitted by the RPC generator. */
export interface WireSchema {
  readonly types: readonly WireType[]
  readonly methods: Readonly<Record<string, readonly [request: number, response: number]>>
}

export function convert(
  types: readonly WireType[], index: number, value: unknown, encode: boolean, handlers: JSONHandlers, depth = 0,
): unknown {
  const node = types[index]
  if (node == null || value === undefined) return value
  if (depth > 100) throw new Error('RPC model nesting exceeds the limit')
  if (typeof node === 'string') {
    const handler = Object.hasOwn(handlers, node) ? handlers[node] : undefined
    if (encode) {
      if (value instanceof JSONPresent && !handler) throw new TypeError('Expected a JSON handler for ' + node)
      const raw = handler ? handler.encode(value instanceof JSONPresent ? value.value : value) : JSON.stringify(value)
      if (typeof raw !== 'string') throw new TypeError('Expected JSON text from ' + node)
      return raw
    }
    if (typeof value !== 'string') throw new TypeError('Expected JSON text for ' + node)
    const decoded: unknown = handler ? handler.decode(value) : JSON.parse(value)
    return decoded === undefined ? new JSONPresent(undefined) : decoded
  }
  if (value === null) return value
  const next = (item: number, child: unknown) => convert(types, item, child, encode, handlers, depth + 1)
  if (isContainer(node)) {
    const [kind, item] = node
    if (kind === 'ptr') {
      const target = types[item]
      if (typeof target !== 'string') return next(item, value)
      if (encode && value === JSONNull) return 'null'
      const child = next(item, value)
      if (encode || child !== null) return child
      return Object.hasOwn(handlers, target) ? new JSONPresent(null) : JSONNull
    }
    if (kind === 'list') return Array.isArray(value) ? value.map(child => next(item, child)) : value
    return typeof value === 'object'
      ? Object.fromEntries(Object.entries(value).map(([key, child]) => [key, next(item, child)]))
      : value
  }
  return typeof value === 'object'
    ? Object.fromEntries(Object.entries(value).map(([key, child]) => [key, Object.hasOwn(node, key) ? next(node[key]!, child) : child]))
    : value
}

function isContainer(node: object): node is readonly ['ptr' | 'list' | 'map', number] {
  return Array.isArray(node)
}
