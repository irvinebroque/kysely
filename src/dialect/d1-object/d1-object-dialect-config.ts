import type { DatabaseConnection } from '../../driver/database-connection.js'
import type { RootOperationNode } from '../../operation-node/root-operation-node.js'
import type { AbortableOperationOptions } from '../../util/abort.js'

/**
 * Config for the Cloudflare D1 object dialect.
 *
 * This dialect runs SQL inside a SQLite-backed Durable Object using
 * `ctx.storage.sql`.
 */
export interface D1ObjectDialectConfig {
  /**
   * The Durable Object state whose `storage.sql` database Kysely should use.
   */
  readonly ctx: D1ObjectState

  /**
   * Called once when the first query is executed.
   */
  readonly onCreateConnection?: (
    connection: DatabaseConnection,
    options?: AbortableOperationOptions,
  ) => Promise<void>

  /**
   * Receives query timing, replica, and row counter metadata after each query.
   */
  readonly onQuery?: (event: D1ObjectQueryEvent) => void
}

export interface D1ObjectQueryEvent {
  readonly sql: string
  readonly parameters: ReadonlyArray<unknown>
  readonly queryKind: RootOperationNode['kind']
  readonly write: boolean
  readonly transaction: boolean
  readonly servedBy: 'primary' | 'replica'
  readonly durationMs: number
  readonly rowCount: number
  readonly rowsRead?: number
  readonly rowsWritten?: number
}

export interface D1ObjectRuntimeConfig {
  /**
   * Enables or disables Cloudflare's Durable Object read replication for this
   * object. Defaults to `{ mode: 'auto' }`.
   */
  readonly readReplication?:
    | false
    | {
        readonly mode: 'auto' | 'disabled'
        readonly enabled?:
          | boolean
          | ((ctx: D1ObjectState) => boolean | Promise<boolean>)
      }
}

export interface D1ObjectReadReplicationOptions {
  readonly mode: 'auto' | 'disabled'
}

export interface D1ObjectState {
  readonly storage: D1ObjectStorage
  readonly primaryStub?: unknown
  configureReadReplication?(
    options: D1ObjectReadReplicationOptions,
  ): Promise<void>
  blockConcurrencyWhile?<T>(callback: () => Promise<T>): Promise<T> | void
}

export interface D1ObjectStorage {
  readonly sql: D1ObjectSqlStorage
  transaction?<T>(
    closure: (txn: D1ObjectStorageTransaction) => Promise<T>,
  ): Promise<T>
  transactionSync?<T>(closure: () => T): T
  getCurrentBookmark?(): Promise<string>
  getBookmarkForTime?(timestamp: number | Date): Promise<string>
  onNextSessionRestoreBookmark?(bookmark: string): Promise<string>
  waitForBookmark?(bookmark: string): Promise<void>
}

export interface D1ObjectStorageTransaction {
  rollback(): void
}

export interface D1ObjectSqlStorage {
  exec<R extends D1ObjectSqlStorageRow = D1ObjectSqlStorageRow>(
    query: string,
    ...bindings: unknown[]
  ): D1ObjectSqlStorageCursor<R>
}

export type D1ObjectSqlStorageValue =
  | ArrayBuffer
  | string
  | number
  | bigint
  | null

export type D1ObjectSqlStorageRow = Record<string, D1ObjectSqlStorageValue>

export interface D1ObjectSqlStorageCursor<
  R extends D1ObjectSqlStorageRow = D1ObjectSqlStorageRow,
> extends Iterable<R> {
  next(): IteratorResult<R>
  toArray(): R[]
  raw<T extends D1ObjectSqlStorageValue[]>(): IterableIterator<T>
  readonly rowsRead?: number
  readonly rowsWritten?: number
}

export interface D1ObjectMethodRequest {
  readonly method: string
  readonly args: readonly unknown[]
  readonly bookmark?: string | null
}

export interface D1ObjectMethodResponse<T = unknown> {
  readonly value: T
  readonly bookmark?: string
}

export type D1ObjectReservedMethod =
  | 'runD1ObjectMethod'
  | 'runKyselyD1ObjectMethod'

type AnyMethod = (...args: any[]) => any

type D1ObjectMethodKey<TObject extends object> = {
  [K in keyof TObject]: K extends D1ObjectReservedMethod
    ? never
    : TObject[K] extends AnyMethod
      ? K
      : never
}[keyof TObject]

export type D1ObjectSessionClient<TObject extends object> = {
  [K in D1ObjectMethodKey<TObject>]: TObject[K] extends (
    ...args: infer Args
  ) => infer Result
    ? (...args: Args) => Promise<Awaited<Result>>
    : never
}

export interface D1ObjectSessionStub {
  runD1ObjectMethod(
    request: D1ObjectMethodRequest,
  ): Promise<D1ObjectMethodResponse>
}

export interface D1ObjectSessionOptions {
  readonly bookmark?: string | null
}

export interface D1ObjectSession<TObject extends object> {
  readonly client: D1ObjectSessionClient<TObject>
  readonly bookmark: string | undefined
  getBookmark(): string | undefined
  setBookmark(bookmark: string | null | undefined): void
}
