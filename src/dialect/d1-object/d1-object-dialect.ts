import type { Driver } from '../../driver/driver.js'
import type { Kysely } from '../../kysely.js'
import type { QueryCompiler } from '../../query-compiler/query-compiler.js'
import type { Dialect } from '../dialect.js'
import type { DatabaseIntrospector } from '../database-introspector.js'
import type { DialectAdapter } from '../dialect-adapter.js'
import { SqliteAdapter } from '../sqlite/sqlite-adapter.js'
import { SqliteIntrospector } from '../sqlite/sqlite-introspector.js'
import { SqliteQueryCompiler } from '../sqlite/sqlite-query-compiler.js'
import { freeze } from '../../util/object-utils.js'
import type { D1ObjectDialectConfig } from './d1-object-dialect-config.js'
import { D1ObjectDriver } from './d1-object-driver.js'

/**
 * Cloudflare D1 object dialect.
 *
 * This dialect executes SQLite SQL inside a SQLite-backed Durable Object using
 * `ctx.storage.sql`.
 */
export class D1ObjectDialect implements Dialect {
  readonly #config: D1ObjectDialectConfig

  constructor(config: D1ObjectDialectConfig) {
    this.#config = freeze({ ...config })
  }

  createDriver(): Driver {
    return new D1ObjectDriver(this.#config)
  }

  createQueryCompiler(): QueryCompiler {
    return new SqliteQueryCompiler()
  }

  createAdapter(): DialectAdapter {
    return new SqliteAdapter()
  }

  createIntrospector(db: Kysely<any>): DatabaseIntrospector {
    return new SqliteIntrospector(db)
  }
}
