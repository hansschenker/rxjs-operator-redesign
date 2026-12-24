import * as rx from 'rxjs'
import type { MonoTypeOperatorFunction, Observable, ObservableInput, ObservableInputTuple, ObservedValueOf, OperatorFunction, RepeatConfig, RetryConfig } from 'rxjs'
import { defaultIf, type DefaultCondition, type DefaultProvider } from '../fallback/index.js'

export type RetryPolicy =
  | ['count', count?: number]
  | ['config', RetryConfig]
  | ['when', (errors: Observable<unknown>) => ObservableInput<unknown>]
export const retryD = <T>(...policy: RetryPolicy): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'count': return rx.retry(policy[1])
    case 'config': return rx.retry(policy[1])
    case 'when': return rx.retryWhen(policy[1])
  }
}
export type RepeatPolicy =
  | ['count', count?: number]
  | ['config', RepeatConfig]
  | ['when', (completions: Observable<void>) => ObservableInput<unknown>]
export const repeatD = <T>(...policy: RepeatPolicy): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'count': return rx.repeat(policy[1])
    case 'config': return rx.repeat(policy[1])
    case 'when': return rx.repeatWhen(policy[1])
  }
}

export function errorD<T, O extends ObservableInput<unknown>>(kind: 'catch', selector: (error: unknown, caught: Observable<T>) => O): OperatorFunction<T, T | ObservedValueOf<O>>
export function errorD<T, A extends readonly unknown[]>(kind: 'resumeWith', ...sources: [...ObservableInputTuple<A>]): OperatorFunction<T, T | A[number]>
export function errorD<A extends readonly unknown[]>(kind: 'resume', ...sources: [...ObservableInputTuple<A>]): Observable<A[number]>
export function errorD(kind: 'throw', factory: () => unknown): Observable<never>
export function errorD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'catch': return rx.catchError(args[0])
    case 'resumeWith': return rx.onErrorResumeNextWith(...args)
    case 'resume': return rx.onErrorResumeNext(...args)
    case 'throw': return rx.throwError(args[0])
    default: throw new TypeError('Unknown error policy')
  }
}

// Keep the established defaultIf API; expose native empty assertion as a sibling policy.
export function fallbackD<T, R>(kind: 'empty', value: R): OperatorFunction<T, T | R>
export function fallbackD<T>(kind: 'throwIfEmpty', factory?: () => unknown): MonoTypeOperatorFunction<T>
export function fallbackD<T, R>(kind: 'default', conditions: DefaultCondition<T> | readonly DefaultCondition<T>[], fallback: DefaultProvider<R>): OperatorFunction<T, T | R>
export function fallbackD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'empty': return rx.defaultIfEmpty(args[0])
    case 'throwIfEmpty': return rx.throwIfEmpty(args[0])
    case 'default': return defaultIf(args[0], args[1])
    default: throw new TypeError('Unknown fallback policy')
  }
}
