import * as rx from 'rxjs'
import type { MonoTypeOperatorFunction, Observable, ObservableInput, ObservedValueOf, OperatorFunction, SchedulerLike, ThrottleConfig, TimestampProvider, Timestamp, TimeInterval, TimeoutConfig } from 'rxjs'

type Duration<T> = (value: T) => ObservableInput<unknown>
export type TimePolicy<T> = ['time', duration: number, scheduler?: SchedulerLike] | ['duration', Duration<T>]
export type SamplePolicy = ['time', period: number, scheduler?: SchedulerLike] | ['signal', ObservableInput<unknown>]
export type ThrottlePolicy<T> = ['time', duration: number, scheduler?: SchedulerLike, config?: ThrottleConfig] | ['duration', Duration<T>, config?: ThrottleConfig]

export const debounceD = <T>(...policy: TimePolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'time': return rx.debounceTime(policy[1], policy[2])
    case 'duration': return rx.debounce(policy[1])
  }
}
export const auditD = <T>(...policy: TimePolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'time': return rx.auditTime(policy[1], policy[2])
    case 'duration': return rx.audit(policy[1])
  }
}
export const sampleD = <T>(...policy: SamplePolicy): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'time': return rx.sampleTime(policy[1], policy[2])
    case 'signal': return rx.sample(policy[1])
  }
}
export const throttleD = <T>(...policy: ThrottlePolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'time': return rx.throttleTime(policy[1], policy[2], policy[3])
    case 'duration': return rx.throttle(policy[1], policy[2])
  }
}
export type GatePolicy<T> =
  | ['debounce' | 'audit', ...TimePolicy<T>]
  | ['sample', ...SamplePolicy]
  | ['throttle', ...ThrottlePolicy<T>]
export const gateD = <T>(...policy: GatePolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'debounce': return policy[1] === 'time' ? debounceD('time', policy[2], policy[3]) : debounceD('duration', policy[2])
    case 'audit': return policy[1] === 'time' ? auditD('time', policy[2], policy[3]) : auditD('duration', policy[2])
    case 'sample': return policy[1] === 'time' ? sampleD('time', policy[2], policy[3]) : sampleD('signal', policy[2])
    case 'throttle': return policy[1] === 'time' ? throttleD('time', policy[2], policy[3], policy[4]) : throttleD('duration', policy[2], policy[3])
  }
}

export type DelayPolicy<T> = ['time', due: number | Date, scheduler?: SchedulerLike] | ['when', (value: T, index: number) => ObservableInput<unknown>, subscriptionDelay?: Observable<unknown>]
export const delayD = <T>(...policy: DelayPolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'time': return rx.delay(policy[1], policy[2])
    case 'when': return policy[2] ? rx.delayWhen(policy[1], policy[2]) : rx.delayWhen(policy[1])
  }
}

export function timeD<T>(kind: 'timestamp', provider?: TimestampProvider): OperatorFunction<T, Timestamp<T>>
export function timeD<T>(kind: 'interval', scheduler?: SchedulerLike): OperatorFunction<T, TimeInterval<T>>
export function timeD<T>(...policy: ['timestamp', TimestampProvider?] | ['interval', SchedulerLike?]): OperatorFunction<T, Timestamp<T> | TimeInterval<T>> {
  switch (policy[0]) {
    case 'timestamp': return rx.timestamp(policy[1])
    case 'interval': return rx.timeInterval(policy[1])
  }
}
export function timeoutD<T>(kind: 'time', due: number | Date, scheduler?: SchedulerLike): MonoTypeOperatorFunction<T>
export function timeoutD<T, O extends ObservableInput<unknown>, M = unknown>(kind: 'config', config: TimeoutConfig<T, O, M> & { with: NonNullable<TimeoutConfig<T, O, M>['with']> }): OperatorFunction<T, T | ObservedValueOf<O>>
export function timeoutD<T, M = unknown>(kind: 'config', config: Omit<TimeoutConfig<T, ObservableInput<T>, M>, 'with'> & { with?: never }): MonoTypeOperatorFunction<T>
export function timeoutD<T, R>(kind: 'with', due: number | Date, fallback: ObservableInput<R>, scheduler?: SchedulerLike): OperatorFunction<T, T | R>
export function timeoutD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'time': return typeof args[0] === 'number' ? rx.timeout(args[0], args[1]) : rx.timeout(args[0] as Date, args[1])
    case 'config': return rx.timeout(args[0])
    case 'with': return typeof args[0] === 'number' ? rx.timeoutWith(args[0], args[1], args[2]) : rx.timeoutWith(args[0] as Date, args[1], args[2])
    default: throw new TypeError('Unknown timeout policy')
  }
}
