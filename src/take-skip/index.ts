import {
  take, takeLast, takeWhile, takeUntil,
  skip, skipLast, skipWhile, skipUntil,
  type MonoTypeOperatorFunction, type OperatorFunction, type ObservableInput
} from 'rxjs'

type Predicate<T> = (value: T, index: number) => boolean
type SkipPolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>]
  | ['until', ObservableInput<unknown>]

type TakePolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>, inclusive?: boolean]
  | ['until', ObservableInput<unknown>]

export function takeD<T, S extends T>(
  policy: 'while',
  predicate: (value: T, index: number) => value is S,
  inclusive?: false
): OperatorFunction<T, S>
export function takeD<T>(...policy: TakePolicy<T>): MonoTypeOperatorFunction<T>
export function takeD<T>(...policy: TakePolicy<T>): MonoTypeOperatorFunction<T> {
  switch (policy[0]) {
    case 'count': return take(policy[1])
    case 'last': return takeLast(policy[1])
    case 'while': return takeWhile(policy[1], policy[2])
    case 'until': return takeUntil(policy[1])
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
