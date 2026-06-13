import type { CompiledQuery } from '../../query-compiler/compiled-query.js'
import type {
  D1ObjectMethodRequest,
  D1ObjectMethodResponse,
  D1ObjectRuntimeConfig,
  D1ObjectSession,
  D1ObjectSessionClient,
  D1ObjectSessionOptions,
  D1ObjectSessionStub,
  D1ObjectState,
} from './d1-object-dialect-config.js'

const configuredStates = new WeakSet<D1ObjectState>()

const RESERVED_OBJECT_METHODS = new Set([
  'constructor',
  'runD1ObjectMethod',
  'runKyselyD1ObjectMethod',
])

const OBJECT_PROTOTYPE_METHODS = new Set(
  Object.getOwnPropertyNames(Object.prototype),
)

export function setupD1Object(
  ctx: D1ObjectState,
  config: D1ObjectRuntimeConfig = {},
): void {
  if (configuredStates.has(ctx)) {
    return
  }

  configuredStates.add(ctx)

  const configure = async (): Promise<void> => {
    if (isD1ObjectReplica(ctx)) {
      return
    }

    if (config.readReplication === false) {
      if (typeof ctx.configureReadReplication !== 'function') {
        return
      }

      await ctx.configureReadReplication({ mode: 'disabled' })
      return
    }

    if (typeof ctx.configureReadReplication !== 'function') {
      throw new Error(
        'D1 object read replication is not available in this runtime',
      )
    }

    const readReplication = config.readReplication ?? { mode: 'auto' as const }
    const enabled = readReplication.enabled

    if (
      enabled !== undefined &&
      !(typeof enabled === 'function' ? await enabled(ctx) : enabled)
    ) {
      await ctx.configureReadReplication({ mode: 'disabled' })
      return
    }

    await ctx.configureReadReplication({ mode: readReplication.mode })
  }

  if (ctx.blockConcurrencyWhile) {
    void ctx.blockConcurrencyWhile(configure)
  } else {
    void configure()
  }
}

export function isD1ObjectReplica(ctx: D1ObjectState): boolean {
  return ctx.primaryStub !== undefined
}

export async function waitForD1ObjectBookmark(
  ctx: D1ObjectState,
  bookmark: string | null | undefined,
): Promise<void> {
  if (!bookmark) {
    return
  }

  if (typeof ctx.storage.waitForBookmark !== 'function') {
    throw new Error(
      'D1 object bookmark waiting is not available in this runtime',
    )
  }

  await ctx.storage.waitForBookmark(bookmark)
}

export async function getCurrentD1ObjectBookmark(
  ctx: D1ObjectState,
): Promise<string | undefined> {
  if (typeof ctx.storage.getCurrentBookmark !== 'function') {
    return undefined
  }

  return await ctx.storage.getCurrentBookmark()
}

export function createD1ObjectSession<TObject extends object>(
  stub: D1ObjectSessionStub,
  options: D1ObjectSessionOptions = {},
): D1ObjectSession<TObject> {
  let bookmark = options.bookmark ?? undefined
  let pending = Promise.resolve()

  const client = new Proxy(Object.create(null), {
    get(_target, property) {
      if (typeof property !== 'string' || property === 'then') {
        return undefined
      }

      return (...args: unknown[]) => {
        const call = pending.then(async () => {
          const response = await stub.runD1ObjectMethod({
            method: property,
            args,
            bookmark,
          })

          bookmark = response.bookmark
          return response.value
        })

        pending = call.then(
          () => undefined,
          () => undefined,
        )

        return call
      }
    },
  }) as D1ObjectSessionClient<TObject>

  return {
    client,
    get bookmark() {
      return bookmark
    },
    getBookmark() {
      return bookmark
    },
    setBookmark(nextBookmark) {
      bookmark = nextBookmark ?? undefined
    },
  }
}

export async function runD1ObjectMethod<TObject extends object>(
  target: TObject,
  ctx: D1ObjectState,
  request: D1ObjectMethodRequest,
): Promise<D1ObjectMethodResponse> {
  const method = getD1ObjectMethod(target, request.method)

  await waitForD1ObjectBookmark(ctx, request.bookmark)

  const value = await method.apply(target, [...request.args])
  const bookmark = await getCurrentD1ObjectBookmark(ctx)

  return { value, bookmark }
}

export function isD1ObjectWriteQuery(compiledQuery: CompiledQuery): boolean {
  if (compiledQuery.query.kind === 'SelectQueryNode') {
    return false
  }

  if (compiledQuery.query.kind === 'RawNode') {
    return isD1ObjectMutationSql(compiledQuery.sql)
  }

  return true
}

export function isD1ObjectMutationSql(sql: string): boolean {
  const token = getFirstSqlToken(sql)

  if (!token) {
    return true
  }

  return token !== 'select' && token !== 'explain'
}

function getD1ObjectMethod<TObject extends object>(
  target: TObject,
  methodName: string,
): (...args: readonly unknown[]) => unknown {
  if (
    RESERVED_OBJECT_METHODS.has(methodName) ||
    OBJECT_PROTOTYPE_METHODS.has(methodName) ||
    methodName.startsWith('_')
  ) {
    throw new Error(
      `D1 object method '${methodName}' cannot be called through a D1 object session`,
    )
  }

  const method = (target as Record<string, unknown>)[methodName]

  if (typeof method !== 'function') {
    throw new Error(`D1 object method '${methodName}' does not exist`)
  }

  return method as (...args: readonly unknown[]) => unknown
}

function getFirstSqlToken(sql: string): string | undefined {
  let source = sql.trimStart()

  while (source.startsWith('--') || source.startsWith('/*')) {
    if (source.startsWith('--')) {
      const newlineIndex = source.indexOf('\n')
      source =
        newlineIndex === -1 ? '' : source.slice(newlineIndex + 1).trimStart()
      continue
    }

    const commentEndIndex = source.indexOf('*/')

    if (commentEndIndex === -1) {
      return undefined
    }

    source = source.slice(commentEndIndex + 2).trimStart()
  }

  return /^[A-Za-z]+/.exec(source)?.[0].toLowerCase()
}
