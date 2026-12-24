import { defer, EMPTY, materialize, mergeMap, of, throwError, type OperatorFunction } from 'rxjs'

export type DefaultCondition<T> = 'empty' | 'error' | 'nullish' | ((value: T) => boolean)
export type DefaultProvider<R> = R | ((error?: unknown) => R)

// A function argument is a lazy factory. To emit a function, return it from a factory.
export function defaultIf<T, R = T>(
  conditions: DefaultCondition<T> | readonly DefaultCondition<T>[],
  fallback: DefaultProvider<R>
): OperatorFunction<T, T | R> {
  const list = typeof conditions === 'string' || typeof conditions === 'function'
    ? [conditions] : [...conditions]
  const onEmpty = list.includes('empty')
  const onError = list.includes('error')
  const onNullish = list.includes('nullish')
  const predicates = list.filter((condition): condition is (value: T) => boolean =>
    typeof condition === 'function')
  const resolve = (error?: unknown): R =>
    typeof fallback === 'function' ? (fallback as (error?: unknown) => R)(error) : fallback

  return source => defer(() => {
    let seen = false
    return source.pipe(
      materialize(),
      mergeMap(notification => {
        switch (notification.kind) {
          case 'N': {
            seen = true
            const value = notification.value
            return of((onNullish && value == null) || predicates.some(test => test(value))
              ? resolve() : value)
          }
          case 'E':
            return onError ? of(resolve(notification.error)) : throwError(() => notification.error)
          case 'C':
            return onEmpty && !seen ? of(resolve()) : EMPTY
        }
      })
    )
  })
}

export const defaultIfError = <T, R = T>(fallback: DefaultProvider<R>): OperatorFunction<T, T | R> =>
  defaultIf<T, R>('error', fallback)
