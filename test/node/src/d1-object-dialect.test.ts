import {
  createD1ObjectSession,
  D1ObjectDialect,
  D1ObjectReplicaWriteError,
  type D1ObjectMethodRequest,
  type D1ObjectQueryEvent,
  type D1ObjectReadReplicationOptions,
  type D1ObjectSqlStorageCursor,
  type D1ObjectSqlStorageRow,
  type D1ObjectSqlStorageValue,
  type D1ObjectState,
  type Generated,
  Kysely,
  runD1ObjectMethod,
  setupD1Object,
  sql,
} from '../../../dist/index.js'
import { expect } from './test-setup.js'

interface Person {
  id: Generated<number>
  name: string
}

interface Database {
  person: Person
}

describe('D1ObjectDialect', () => {
  it('executes select queries through Durable Object SQL storage', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.enqueueRows([{ id: 1, name: 'Jennifer' }])
    const events: D1ObjectQueryEvent[] = []
    const { db } = createDb(storage, { onQuery: (event) => events.push(event) })

    const rows = await db
      .selectFrom('person')
      .select(['id', 'name'])
      .where('id', '=', 1)
      .execute()

    expect(rows).to.eql([{ id: 1, name: 'Jennifer' }])
    expect(storage.calls[0]).to.eql({
      sql: 'select "id", "name" from "person" where "id" = ?',
      parameters: [1],
      transaction: false,
    })
    expect(events[0]).to.include({
      queryKind: 'SelectQueryNode',
      write: false,
      transaction: false,
      servedBy: 'primary',
      rowCount: 1,
    })

    await db.destroy()
  })

  it('returns write metadata from SQLite changes and last_insert_rowid', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.changes = 1
    storage.lastInsertRowid = 42
    const { db } = createDb(storage)

    const result = await db
      .insertInto('person')
      .values({ name: 'Jennifer' })
      .executeTakeFirstOrThrow()

    expect(result.numInsertedOrUpdatedRows).to.equal(1n)
    expect(result.insertId).to.equal(42n)
    expect(storage.calls.map((call) => call.sql)).to.eql([
      'insert into "person" ("name") values (?)',
      'select changes() as numAffectedRows, last_insert_rowid() as insertId',
    ])

    await db.destroy()
  })

  it('rejects write queries on replicas', async () => {
    const storage = new FakeD1ObjectStorage()
    const { db } = createDb(storage, { primaryStub: {} })

    await expect(
      db.insertInto('person').values({ name: 'Jennifer' }).execute(),
    ).to.be.rejectedWith(D1ObjectReplicaWriteError)

    expect(storage.calls).to.eql([])

    await db.destroy()
  })

  it('allows explicit raw select queries on replicas', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.enqueueRows([{ ok: 1 }])
    const { db } = createDb(storage, { primaryStub: {} })

    const result = await sql<{ ok: number }>`select 1 as ok`.execute(db)

    expect(result.rows).to.eql([{ ok: 1 }])
    expect(storage.calls[0]?.sql).to.equal('select 1 as ok')

    await db.destroy()
  })

  it('queues transaction queries into ctx.storage.transaction', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.changes = 1
    storage.lastInsertRowid = 1
    const { db } = createDb(storage)

    await db.transaction().execute(async (trx) => {
      await trx.insertInto('person').values({ name: 'Jennifer' }).execute()
      await trx.insertInto('person').values({ name: 'Arnold' }).execute()
    })

    expect(storage.transactionCalls).to.equal(1)
    expect(storage.rollbackCalls).to.equal(0)
    expect(storage.calls.every((call) => call.transaction)).to.equal(true)

    await db.destroy()
  })

  it('rolls back failed transactions', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.changes = 1
    const { db } = createDb(storage)

    await expect(
      db.transaction().execute(async (trx) => {
        await trx.insertInto('person').values({ name: 'Jennifer' }).execute()
        throw new Error('boom')
      }),
    ).to.be.rejectedWith('boom')

    expect(storage.transactionCalls).to.equal(1)
    expect(storage.rollbackCalls).to.equal(1)

    await db.destroy()
  })

  it('sets up read replication on primary objects', async () => {
    const storage = new FakeD1ObjectStorage()
    const configured: D1ObjectReadReplicationOptions[] = []
    const ctx = createCtx(storage, {
      configureReadReplication: async (config) => {
        configured.push(config)
      },
    })

    setupD1Object(ctx)
    await Promise.resolve()

    expect(configured).to.eql([{ mode: 'auto' }])
  })

  it('wraps object methods with bookmark sessions', async () => {
    const storage = new FakeD1ObjectStorage()
    storage.bookmark = 'bookmark-1'
    const ctx = createCtx(storage)
    const object = new TestD1Object(ctx)
    const session = createD1ObjectSession<TestD1Object>(object, {
      bookmark: 'bookmark-0',
    })

    const posts = await session.client.listPosts(10)

    expect(posts).to.eql([{ id: 10 }])
    expect(storage.waitedBookmarks).to.eql(['bookmark-0'])
    expect(session.getBookmark()).to.equal('bookmark-1')
  })
})

class TestD1Object {
  readonly #ctx: D1ObjectState

  constructor(ctx: D1ObjectState) {
    this.#ctx = ctx
  }

  async listPosts(limit: number): Promise<{ id: number }[]> {
    return [{ id: limit }]
  }

  async runD1ObjectMethod(request: D1ObjectMethodRequest) {
    return runD1ObjectMethod(this, this.#ctx, request)
  }
}

class FakeD1ObjectStorage {
  readonly calls: {
    sql: string
    parameters: unknown[]
    transaction: boolean
  }[] = []
  readonly waitedBookmarks: string[] = []

  changes = 0
  lastInsertRowid = 0
  bookmark = 'bookmark'
  transactionCalls = 0
  rollbackCalls = 0

  #rows: D1ObjectSqlStorageRow[][] = []
  #inTransaction = false

  readonly sql = {
    exec: <R extends D1ObjectSqlStorageRow>(
      query: string,
      ...parameters: unknown[]
    ): D1ObjectSqlStorageCursor<R> => {
      this.calls.push({
        sql: query,
        parameters,
        transaction: this.#inTransaction,
      })

      if (
        query ===
        'select changes() as numAffectedRows, last_insert_rowid() as insertId'
      ) {
        return new FakeCursor<R>([
          {
            numAffectedRows: this.changes,
            insertId: this.lastInsertRowid,
          } as unknown as R,
        ])
      }

      return new FakeCursor<R>((this.#rows.shift() ?? []) as R[])
    },
  }

  enqueueRows(rows: D1ObjectSqlStorageRow[]): void {
    this.#rows.push(rows)
  }

  async transaction<T>(
    closure: (txn: { rollback(): void }) => Promise<T>,
  ): Promise<T> {
    this.transactionCalls++
    this.#inTransaction = true
    let rolledBack = false

    try {
      return await closure({
        rollback: () => {
          rolledBack = true
        },
      })
    } finally {
      this.#inTransaction = false

      if (rolledBack) {
        this.rollbackCalls++
      }
    }
  }

  async waitForBookmark(bookmark: string): Promise<void> {
    this.waitedBookmarks.push(bookmark)
  }

  async getCurrentBookmark(): Promise<string> {
    return this.bookmark
  }
}

class FakeCursor<
  R extends D1ObjectSqlStorageRow,
> implements D1ObjectSqlStorageCursor<R> {
  readonly rowsRead: number
  readonly rowsWritten = 0
  #index = 0

  constructor(readonly rows: R[]) {
    this.rowsRead = rows.length
  }

  next(): IteratorResult<R> {
    const value = this.rows[this.#index++]

    if (value === undefined) {
      return { done: true, value: undefined }
    }

    return { done: false, value }
  }

  toArray(): R[] {
    return this.rows
  }

  raw<T extends D1ObjectSqlStorageValue[]>(): IterableIterator<T> {
    return this.rows.map((row) => Object.values(row) as T)[Symbol.iterator]()
  }

  [Symbol.iterator](): Iterator<R> {
    return this.rows[Symbol.iterator]()
  }
}

function createDb(
  storage: FakeD1ObjectStorage,
  options: {
    primaryStub?: unknown
    onQuery?: (event: D1ObjectQueryEvent) => void
  } = {},
): { db: Kysely<Database>; ctx: D1ObjectState } {
  const ctx = createCtx(storage, { primaryStub: options.primaryStub })

  return {
    ctx,
    db: new Kysely<Database>({
      dialect: new D1ObjectDialect({
        ctx,
        onQuery: options.onQuery,
      }),
    }),
  }
}

function createCtx(
  storage: FakeD1ObjectStorage,
  options: {
    primaryStub?: unknown
    configureReadReplication?: (
      config: D1ObjectReadReplicationOptions,
    ) => Promise<void>
  } = {},
): D1ObjectState {
  return {
    storage,
    primaryStub: options.primaryStub,
    configureReadReplication: options.configureReadReplication,
    async blockConcurrencyWhile<T>(callback: () => Promise<T>): Promise<T> {
      return await callback()
    },
  }
}
