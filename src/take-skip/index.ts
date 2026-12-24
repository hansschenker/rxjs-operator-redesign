import {
  take, takeLast, takeWhile, takeUntil, first, last, elementAt,
  skip, skipLast, skipWhile, skipUntil,
  type MonoTypeOperatorFunction, type OperatorFunction, type ObservableInput, type Observable
} from 'rxjs'

type Predicate<T> = (value: T, index: number) => boolean
export type SkipPolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>]
  | ['until', ObservableInput<unknown>]

export type TakePolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>, inclusive?: boolean]
  | ['until', ObservableInput<unknown>]

export function takeD<T, S extends T>(
  policy: 'while',
  predicate: (value: T, index: number) => value is S,
  inclusive?: false
): OperatorFunction<T, S>
export function takeD<T, S extends T>(
  policy: 'first' | 'lastMatch',
  predicate: (value: T, index: number, source: Observable<T>) => value is S
): OperatorFunction<T, S>
export function takeD<T, S extends T, D>(
  policy: 'first' | 'lastMatch',
  predicate: (value: T, index: number, source: Observable<T>) => value is S,
  defaultValue: D
): OperatorFunction<T, S | D>
export function takeD<T, D = T>(
  policy: 'first' | 'lastMatch',
  predicate?: ((value: T, index: number, source: Observable<T>) => boolean) | null,
  defaultValue?: D
): OperatorFunction<T, T | D>
export function takeD<T, D = T>(policy: 'position', index: number, defaultValue?: D): OperatorFunction<T, T | D>
export function takeD<T>(...policy: TakePolicy<T>): MonoTypeOperatorFunction<T>
export function takeD<T, D>(
  ...policy: TakePolicy<T> |
    ['first' | 'lastMatch', predicate?: ((value: T, index: number, source: Observable<T>) => boolean) | null, defaultValue?: D] |
    ['position', number, defaultValue?: D]
): OperatorFunction<T, T | D> {
  switch (policy[0]) {
    case 'count': return take(policy[1])
    case 'last': return takeLast(policy[1])
    case 'while': return takeWhile(policy[1], policy[2])
    case 'until': return takeUntil(policy[1])
    // Supplying undefined explicitly is different from omitting a default.
    case 'first': return policy.length === 3
      ? policy[1] ? first<T, D>(policy[1], policy[2] as D) : first<T, D>(null, policy[2] as D)
      : policy[1] ? first<T>(policy[1]) : first<T>()
    case 'lastMatch': return policy.length === 3
      ? policy[1] ? last<T, D>(policy[1], policy[2] as D) : last<T, D>(null, policy[2] as D)
      : policy[1] ? last<T>(policy[1]) : last<T>()
    case 'position': return policy.length === 3 ? elementAt<T, D>(policy[1], policy[2] as D) : elementAt<T>(policy[1])
  }
}

export const skipD = <T>(...policy: SkipPolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'count': return skip(policy[1])
    case 'last': return skipLast(policy[1])
    case 'while': return skipWhile(policy[1])
    case 'until': return skipUntil(policy[1])
  }
}
