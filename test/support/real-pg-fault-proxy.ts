/**
 * Thin transparent fault-injection Proxy wrapping a REAL Bun.SQL connection to a real
 * PostgreSQL database. Every normal query executes against PostgreSQL; targeted calls
 * can inject real SQLSTATE errors (e.g. 55P03) or deterministic concurrency barriers
 * without replacing SQL/TransactionSQL with fake in-memory objects.
 */
import type { SQL } from 'bun';

export type PgFaultAction =
  | 'forward'
  | { readonly throwError: Error }
  | { readonly beforeWait: Promise<void> }
  | { readonly afterWait: Promise<void>; readonly onAfter?: () => void };

export interface RealPgFaultProxyOptions {
  onQuery?: (sqlText: string, callIndex: number) => PgFaultAction | Promise<PgFaultAction>;
  onBegin?: (callIndex: number) => PgFaultAction | Promise<PgFaultAction>;
}

export interface RealPgFaultProxyHandle {
  readonly sql: SQL;
  readonly queries: string[];
}

export function createPgError(message: string, code: string, errno?: string): Error {
  const err = new Error(message) as Error & { code?: string; errno?: string };
  err.code = code;
  if (errno !== undefined) err.errno = errno;
  return err;
}

function sqlFromArgs(args: unknown[]): string {
  const first = args[0];
  if (Array.isArray(first) && 'raw' in first) {
    return (first as readonly string[]).join('?');
  }
  if (typeof first === 'string') return first;
  return '';
}

function wrapSqlCallable<T extends object>(
  target: T,
  queries: string[],
  counter: { n: number },
  options: RealPgFaultProxyOptions
): T {
  const invoke = async (fn: (...a: unknown[]) => unknown, thisArg: unknown, args: unknown[]) => {
    const text = sqlFromArgs(args);
    const idx = ++counter.n;
    queries.push(text);
    const action = (await options.onQuery?.(text, idx)) ?? 'forward';
    if (action !== 'forward' && 'throwError' in action) {
      throw action.throwError;
    }
    if (action !== 'forward' && 'beforeWait' in action) {
      await action.beforeWait;
    }
    const result = await Reflect.apply(fn, thisArg, args);
    if (action !== 'forward' && 'afterWait' in action) {
      action.onAfter?.();
      await action.afterWait;
    }
    return result;
  };

  return new Proxy(target, {
    apply(fn, thisArg, args) {
      return invoke(fn as (...a: unknown[]) => unknown, thisArg, args);
    },
    get(obj, prop, receiver) {
      const value = Reflect.get(obj, prop, receiver);
      if (prop === 'unsafe' && typeof value === 'function') {
        const unsafeFn = value as (...a: unknown[]) => unknown;
        return (...args: unknown[]) => {
          let useSimple = false;
          let started: Promise<unknown> | null = null;
          const run = (): Promise<unknown> => {
            if (!started) {
              started = invoke(
                (...callArgs: unknown[]) => {
                  const query = Reflect.apply(unsafeFn, obj, callArgs) as {
                    simple?: () => unknown;
                  };
                  return useSimple && typeof query?.simple === 'function' ? query.simple() : query;
                },
                obj,
                args
              );
            }
            return started;
          };
          const handle: PromiseLike<unknown> & {
            simple: () => typeof handle;
            catch: Promise<unknown>['catch'];
            finally: Promise<unknown>['finally'];
          } = {
            simple() {
              useSimple = true;
              return handle;
            },
            then(onfulfilled, onrejected) {
              return run().then(onfulfilled, onrejected);
            },
            catch(onrejected) {
              return run().catch(onrejected);
            },
            finally(onfinally) {
              return run().finally(onfinally);
            },
          };
          return handle;
        };
      }
      if (prop === 'begin' && typeof value === 'function') {
        return async (...args: unknown[]) => {
          const idx = ++counter.n;
          const action = (await options.onBegin?.(idx)) ?? 'forward';
          if (action !== 'forward' && 'throwError' in action) {
            throw action.throwError;
          }
          if (action !== 'forward' && 'beforeWait' in action) {
            await action.beforeWait;
          }
          const fnIdx = args.findIndex((a) => typeof a === 'function');
          if (fnIdx >= 0) {
            const origCb = args[fnIdx] as (tx: object) => Promise<unknown>;
            const wrappedArgs = [...args];
            wrappedArgs[fnIdx] = (tx: object) =>
              origCb(wrapSqlCallable(tx, queries, counter, options));
            const res = await Reflect.apply(
              value as (...a: unknown[]) => unknown,
              obj,
              wrappedArgs
            );
            if (action !== 'forward' && 'afterWait' in action) await action.afterWait;
            return res;
          }
          return Reflect.apply(value as (...a: unknown[]) => unknown, obj, args);
        };
      }
      if (typeof value === 'function') {
        return value.bind(obj);
      }
      return value;
    },
  });
}

export function wrapRealPgWithFaultProxy(
  realSql: SQL,
  options: RealPgFaultProxyOptions = {}
): RealPgFaultProxyHandle {
  const queries: string[] = [];
  const counter = { n: 0 };
  const sql = wrapSqlCallable(
    realSql as unknown as object,
    queries,
    counter,
    options
  ) as unknown as SQL;
  return { sql, queries };
}
