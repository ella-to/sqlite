// Type declarations for realtime.js, the browser (and Node 18+) client for
// ella.to/sqlite/realtime.
//
// Both type parameters are optional. Describe your tables and reducers to get
// typed rows, filters, callbacks and calls:
//
//   type Schema = {
//     cards: { id: number; board: string; title: string; pos: number }
//   }
//   type Reducers = {
//     add_card: { title: string }
//   }
//
//   const db = await connect<Schema, Reducers>({
//     url: '/realtime',
//     callUrl: '/call',
//     tables: ['cards'],
//     onInsert: (table, row) => {
//       if (table === 'cards') console.log((row as Schema['cards']).title)
//     },
//   })
//
//   db.rows('cards')                        // Schema['cards'][]
//   await db.call('add_card', { title })    // args checked against Reducers

/** A row as the server sends it: a JSON object keyed by column name. */
export type Row = Record<string, unknown>

/** Table name to row type. */
export type Schema = Record<string, Row>

/** Reducer name to the type of its arguments. */
export type Reducers = Record<string, unknown>

/** A value of a primary key column. */
export type KeyValue = string | number | boolean | null

type TableName<S extends Schema> = keyof S & string

/** An operation a subscription can be limited to. */
export type Op = 'insert' | 'update' | 'delete'

/** A comparison of a filter, as in PostgREST / Supabase. */
export type FilterOp = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte' | 'in' | 'is'

/**
 * A filter on one column, "<op>.<value>":
 * `eq.7`, `gte.10`, `in.(open,closed)`, `is.null`, `is.notnull`, `is.true`.
 */
export type Filter = `${FilterOp}.${string}`

/** A subscription to one table, limited to some operations and rows. */
export type TableSpec<S extends Schema = Schema> = {
  [T in TableName<S>]: {
    table: T
    /** Only these operations; all of them when omitted or empty. */
    ops?: readonly Op[]
    /** Column to filter; several filters on one column must all match. */
    where?: Partial<Record<keyof S[T] & string, Filter | readonly Filter[]>>
  }
}[TableName<S>]

/** A table name subscribes to every operation on every visible row. */
export type TableRequest<S extends Schema = Schema> = TableName<S> | TableSpec<S>

/** Connection status, reported to onStatus. */
export type Status = 'connecting' | 'live' | 'reconnecting' | 'closed' | 'failed'

/** The token, or a function called before every request for a fresh one. */
export type TokenSource = string | null | undefined | (() => string | null | undefined)

/** The response of a reducer call. */
export interface CallResult {
  /** Id of the transaction the reducer made, 0 if it changed no tracked table. */
  tx: number
  /** Change log head after the commit: the cache has the effects once its cursor reaches it. */
  id: number
}

export interface CallOptions {
  /** Resolve only once the cache reflects the call's transaction. Default true. */
  wait?: boolean
}

/** Any row of the subscribed tables: the union of the row types of S. */
export type AnyRow<S extends Schema = Schema> = S[TableName<S>]

export interface Options<S extends Schema = Schema, R extends Reducers = Reducers> {
  /** URL of the realtime SSE handler, without a query. */
  url: string
  /** Base URL of the reducer handler; call() posts to `${callUrl}/${name}`. */
  callUrl?: string
  /** Sent as `Authorization: Bearer <token>`, never in the URL. */
  token?: TokenSource
  /** At least one table. */
  tables: readonly TableRequest<S>[]
  /**
   * The callbacks run after the cache has the whole transaction, first while
   * connect() applies the initial snapshot, before it returns. A callback
   * that throws is logged and does not stop the others.
   */
  //
  // The row is any row of the subscribed tables; narrow it by table with a
  // cast: `if (table === 'cards') render(row as Schema['cards'])`.
  onInsert?: (table: TableName<S>, row: AnyRow<S>, db: Realtime<S, R>) => void
  onUpdate?: (table: TableName<S>, oldRow: AnyRow<S>, newRow: AnyRow<S>, db: Realtime<S, R>) => void
  onDelete?: (table: TableName<S>, row: AnyRow<S>, db: Realtime<S, R>) => void
  /** After every transaction, once the per-row callbacks have run. */
  onTx?: (cursor: number, db: Realtime<S, R>) => void
  onStatus?: (status: Status, db: Realtime<S, R>) => void
  /** fetch to use instead of globalThis.fetch. */
  fetch?: typeof fetch
}

/** A failed reducer call or a refused subscription, with the HTTP status. */
export class CallError extends Error {
  constructor(status: number, message: string)
  readonly name: 'CallError'
  readonly status: number
}

/**
 * A cache of the rows the subscription can see, updated a whole transaction
 * at a time. Most code should use connect(), which waits for the snapshot.
 */
export class Realtime<S extends Schema = Schema, R extends Reducers = Reducers> {
  constructor(options: Options<S, R>)

  readonly url: string
  readonly callUrl: string | null
  /** The last complete transaction in the cache, null before the snapshot. */
  readonly cursor: number | null
  readonly closed: boolean
  /** Resolves once the snapshot is in the cache; rejects on close or a fatal error. */
  readonly ready: Promise<this>

  /** The cached rows of a table, ordered by primary key. */
  rows<T extends TableName<S>>(table: T): S[T][]
  /** A cached row by its primary key value(s), in key column order. */
  get<T extends TableName<S>>(table: T, ...key: KeyValue[]): S[T] | undefined
  /** The number of cached rows of a table. */
  size(table: TableName<S>): number

  /**
   * Runs a reducer. Unless wait is false, it resolves once the cache reflects
   * the transaction the reducer made. Rejects with CallError when the server
   * refuses the call.
   */
  call<N extends keyof R & string>(reducer: N, args?: R[N], options?: CallOptions): Promise<CallResult>
  /** Resolves once the cache has reached change id. */
  waitFor(id: number): Promise<void>
  /** Stops streaming and rejects every pending wait. */
  close(): void
}

/** Opens a Realtime and resolves with it once the initial snapshot is in the cache. */
export function connect<S extends Schema = Schema, R extends Reducers = Reducers>(
  options: Options<S, R>,
): Promise<Realtime<S, R>>
