import * as rx from 'rxjs'
import type { ObservableNotification, Notification, ValueFromNotification, MonoTypeOperatorFunction, OperatorFunction, SchedulerLike, TapObserver } from 'rxjs'

export function insertD<T, A extends readonly unknown[]>(kind: 'start' | 'end', ...values: A): OperatorFunction<T, T | A[number]>
export function insertD<T, A extends unknown[]>(kind: 'startScheduled' | 'endScheduled', scheduler: SchedulerLike, ...values: A): OperatorFunction<T, T | A[number]>
export function insertD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'start': return rx.startWith(...args)
    case 'end': return rx.endWith(...args)
    case 'startScheduled': return rx.startWith(...args.slice(1), args[0])
    case 'endScheduled': return rx.endWith(...args.slice(1), args[0])
    default: throw new TypeError('Unknown insertion policy')
  }
}

export type EffectPolicy<T> =
  | ['tap', observer?: Partial<TapObserver<T>> | ((value: T) => void)]
  | ['finalize', () => void]
export const effectD = <T>(...policy: EffectPolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'tap': return rx.tap(policy[1])
    case 'finalize': return rx.finalize(policy[1])
  }
}

export function notificationD<T>(kind: 'encode'): OperatorFunction<T, Notification<T> & ObservableNotification<T>>
export function notificationD<N extends ObservableNotification<unknown>>(kind: 'decode'): OperatorFunction<N, ValueFromNotification<N>>
export function notificationD(kind: 'encode' | 'decode'): any {
  switch (kind) {
    case 'encode': return rx.materialize()
    case 'decode': return rx.dematerialize()
  }
}

export type SchedulePolicy = ['activate' | 'deliver', scheduler: SchedulerLike, delay?: number]
export const scheduleD = <T>(...policy: SchedulePolicy): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'activate': return rx.subscribeOn(policy[1], policy[2])
    case 'deliver': return rx.observeOn(policy[1], policy[2])
  }
}
