import type {
  DatabaseConnection,
  QueryResult,
} from '../../driver/database-connection.js'
import type { Driver, TransactionSettings } from '../../driver/driver.js'
import type { QueryCompiler } from '../../query-compiler/query-compiler.js'
import type { CompiledQuery } from '../../query-compiler/compiled-query.js'
import type { AbortableOperationOptions } from '../../util/abort.js'
import { performanceNow } from '../../util/performance-now.js'
import { freeze } from '../../util/object-utils.js'
import type {
  D1ObjectDialectConfig,
  D1ObjectQueryEvent,
  D1ObjectSqlStorageRow,
  D1ObjectSqlStorageValue,
  D1ObjectState,
  D1ObjectStorageTransaction,
} from './d1-object-dialect-config.js'
import {
  D1ObjectReplicaWriteError,
  D1ObjectTransactionError,
} from './d1-object-errors.js'
import { isD1ObjectReplica, isD1ObjectWriteQuery } from './d1-object-utils.js'

const WRITE_METADATA_SQL =
  'select changes() as numAffectedRows, last_insert_rowid() as insertId'

export class D1ObjectDriver implements Driver {
  readonly #config: D1ObjectDialectConfig
  #connection?: D1ObjectConnection

  constructor(config: D1ObjectDialectConfig) {
    this.#config = freeze({ ...config })
  }

  async init(options?: AbortableOperationOptions): Promise<void> {
    this.#connection = new D1ObjectConnection(
      this.#config.ctx,
      this.#config.onQuery,
    )

    if (this.#config.onCreateConnection) {
      await this.#config.onCreateConnection(this.#connection, options)
    }
  }

  async acquireConnection(): Promise<DatabaseConnection> {
    return this.#connection!
  }

  async beginTransaction(
    connection: DatabaseConnection,
    _settings: TransactionSettings,
  ): Promise<void> {
    await (connection as D1ObjectConnection).beginTransaction()
  }

  async commitTransaction(connection: DatabaseConnection): Promise<void> {
    await (connection as D1ObjectConnection).commitTransaction()
  }

  async rollbackTransaction(connection: DatabaseConnection): Promise<void> {
    await (connection as D1ObjectConnection).rollbackTransaction()
  }

  async savepoint(
    _connection: DatabaseConnection,
    _savepointName: string,
    _compileQuery: QueryCompiler['compileQuery'],
  ): Promise<void> {
    throw new D1ObjectTransactionError(
      'D1 object dialect does not support savepoints because Cloudflare SQL storage does not support SAVEPOINT statements.',
    )
  }

  async rollbackToSavepoint(
    _connection: DatabaseConnection,
    _savepointName: string,
    _compileQuery: QueryCompiler['compileQuery'],
  ): Promise<void> {
    throw new D1ObjectTransactionError(
      'D1 object dialect does not support savepoints because Cloudflare SQL storage does not support SAVEPOINT statements.',
    )
  }

  async releaseSavepoint(
    _connection: DatabaseConnection,
    _savepointName: string,
    _compileQuery: QueryCompiler['compileQuery'],
  ): Promise<void> {
    throw new D1ObjectTransactionError(
      'D1 object dialect does not support savepoints because Cloudflare SQL storage does not support SAVEPOINT statements.',
    )
  }

  async releaseConnection(): Promise<void> {
    // noop
  }

  async destroy(): Promise<void> {
    // noop
  }
}

class D1ObjectConnection implements DatabaseConnection {
  readonly #ctx: D1ObjectState
  readonly #onQuery?: (event: D1ObjectQueryEvent) => void

  #transaction?: D1ObjectTransactionQueue

  constructor(
    ctx: D1ObjectState,
    onQuery?: (event: D1ObjectQueryEvent) => void,
  ) {
    this.#ctx = ctx
    this.#onQuery = onQuery
  }

  async executeQuery<O>(compiledQuery: CompiledQuery): Promise<QueryResult<O>> {
    if (this.#transaction) {
      return await this.#transaction.executeQuery(() =>
        this.#executeQuery(compiledQuery, true),
      )
    }

    return this.#executeQuery(compiledQuery, false)
  }

  async *streamQuery<R>(
    compiledQuery: CompiledQuery,
    chunkSize: number,
  ): AsyncIterableIterator<QueryResult<R>> {
    const result = await this.executeQuery<R>(compiledQuery)

    for (let i = 0; i < result.rows.length; i += chunkSize) {
      yield {
        rows: result.rows.slice(i, i + chunkSize),
      }
    }
  }

  async beginTransaction(): Promise<void> {
    if (this.#transaction) {
      throw new D1ObjectTransactionError(
        'D1 object dialect does not support nested transactions. Use savepoints only when the dialect supports them.',
      )
    }

    if (!this.#ctx.storage.transaction) {
      throw new D1ObjectTransactionError(
        'D1 object dialect requires ctx.storage.transaction() for Kysely transactions.',
      )
    }

    this.#transaction = new D1ObjectTransactionQueue(this.#ctx)
    await this.#transaction.ready()
  }

  async commitTransaction(): Promise<void> {
    const transaction = this.#transaction

    if (!transaction) {
      throw new D1ObjectTransactionError('No D1 object transaction is active.')
    }

    this.#transaction = undefined
    await transaction.commit()
  }

  async rollbackTransaction(): Promise<void> {
    const transaction = this.#transaction

    if (!transaction) {
      throw new D1ObjectTransactionError('No D1 object transaction is active.')
    }

    this.#transaction = undefined
    await transaction.rollback()
  }

  #executeQuery<O>(
    compiledQuery: CompiledQuery,
    transaction: boolean,
  ): QueryResult<O> {
    const { sql, parameters } = compiledQuery
    const write = isD1ObjectWriteQuery(compiledQuery)

    if (write && isD1ObjectReplica(this.#ctx)) {
      throw new D1ObjectReplicaWriteError(
        'D1 object write queries must run on the primary object. Route known writes using getByName(name, { routingMode: "primary-only" }).',
      )
    }

    const startedAt = performanceNow()
    const cursor = this.#ctx.storage.sql.exec(sql, ...parameters)
    const rows = cursor.toArray() as O[]
    const result = write
      ? this.#createWriteResult<O>(rows)
      : {
          rows,
        }

    this.#onQuery?.({
      sql,
      parameters,
      queryKind: compiledQuery.query.kind,
      write,
      transaction,
      servedBy: isD1ObjectReplica(this.#ctx) ? 'replica' : 'primary',
      durationMs: performanceNow() - startedAt,
      rowCount: rows.length,
      rowsRead: cursor.rowsRead,
      rowsWritten: cursor.rowsWritten,
    })

    return result
  }

  #createWriteResult<O>(rows: O[]): QueryResult<O> {
    const metadata = this.#ctx.storage.sql
      .exec<WriteMetadataRow>(WRITE_METADATA_SQL)
      .next().value

    return {
      insertId: toBigInt(metadata?.insertId),
      numAffectedRows: toBigInt(metadata?.numAffectedRows),
      rows,
    }
  }
}

type WriteMetadataRow = D1ObjectSqlStorageRow & {
  numAffectedRows: D1ObjectSqlStorageValue
  insertId: D1ObjectSqlStorageValue
}

type TransactionCommand =
  | {
      readonly type: 'query'
      readonly execute: () => QueryResult<unknown>
      readonly resolve: (result: QueryResult<unknown>) => void
      readonly reject: (error: unknown) => void
    }
  | {
      readonly type: 'commit'
      readonly resolve: () => void
      readonly reject: (error: unknown) => void
    }
  | {
      readonly type: 'rollback'
      readonly resolve: () => void
      readonly reject: (error: unknown) => void
    }

class D1ObjectTransactionQueue {
  readonly #ctx: D1ObjectState
  readonly #ready: Promise<void>
  readonly #done: Promise<void>

  #resolveReady!: () => void
  #rejectReady!: (error: unknown) => void
  #queue: TransactionCommand[] = []
  #resolveNext?: (command: TransactionCommand) => void
  #closed = false

  constructor(ctx: D1ObjectState) {
    this.#ctx = ctx
    this.#ready = new Promise((resolve, reject) => {
      this.#resolveReady = resolve
      this.#rejectReady = reject
    })

    this.#done = this.#ctx.storage.transaction!(async (txn) => {
      this.#resolveReady()

      while (true) {
        const command = await this.#take()

        if (command.type === 'query') {
          try {
            command.resolve(command.execute())
          } catch (error) {
            command.reject(error)
          }
          continue
        }

        if (command.type === 'rollback') {
          this.#closed = true
          try {
            txn.rollback()
            command.resolve()
          } catch (error) {
            command.reject(error)
            throw error
          }
          return
        }

        this.#closed = true
        command.resolve()
        return
      }
    }).catch((error) => {
      this.#closed = true
      this.#rejectReady(error)
      this.#rejectQueued(error)
      throw error
    })
  }

  async ready(): Promise<void> {
    await this.#ready
  }

  async executeQuery<O>(
    execute: () => QueryResult<O>,
  ): Promise<QueryResult<O>> {
    return await new Promise<QueryResult<O>>((resolve, reject) => {
      this.#push({
        type: 'query',
        execute: execute as () => QueryResult<unknown>,
        resolve: resolve as (result: QueryResult<unknown>) => void,
        reject,
      })
    })
  }

  async commit(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.#push({ type: 'commit', resolve, reject })
    })

    await this.#done
  }

  async rollback(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.#push({ type: 'rollback', resolve, reject })
    })

    await this.#done
  }

  #push(command: TransactionCommand): void {
    if (this.#closed) {
      command.reject(
        new D1ObjectTransactionError('D1 object transaction is closed.'),
      )
      return
    }

    const resolveNext = this.#resolveNext

    if (resolveNext) {
      this.#resolveNext = undefined
      resolveNext(command)
    } else {
      this.#queue.push(command)
    }
  }

  #take(): Promise<TransactionCommand> {
    const command = this.#queue.shift()

    if (command) {
      return Promise.resolve(command)
    }

    return new Promise((resolve) => {
      this.#resolveNext = resolve
    })
  }

  #rejectQueued(error: unknown): void {
    for (const command of this.#queue.splice(0)) {
      command.reject(error)
    }
  }
}

function toBigInt(value: unknown): bigint | undefined {
  if (typeof value === 'bigint') {
    return value
  }

  if (typeof value === 'number' && Number.isFinite(value)) {
    return BigInt(value)
  }

  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    return BigInt(value)
  }

  return undefined
}
