import * as rx from 'rxjs'
import type { Observable, ObservableInput, OperatorFunction, SchedulerLike } from 'rxjs'

type Signal = ObservableInput<unknown>
export type BoundaryPolicy<O> =
  | ['signal', Signal]
  | ['count', size: number, stride?: number]
  | ['time', span: number, interval?: number | null, maxSize?: number, scheduler?: SchedulerLike]
  | ['toggle', ObservableInput<O>, (opening: O) => Signal]
  | ['when', () => Signal]

export function bufferD<T>(kind: 'pairwise'): OperatorFunction<T, [T, T]>
export function bufferD<T, O = unknown>(...policy: BoundaryPolicy<O>): OperatorFunction<T, T[]>
export function bufferD<T, O = unknown>(...policy: BoundaryPolicy<O> | ['pairwise']): OperatorFunction<T, T[]> {
  switch (policy[0]) {
    case 'signal': return rx.buffer(policy[1])
    case 'count': return rx.bufferCount(policy[1], policy[2])
    case 'time': return rx.bufferTime(policy[1], policy[2], policy[3] ?? Infinity, policy[4] ?? rx.asyncScheduler)
    case 'toggle': return rx.bufferToggle(policy[1], policy[2])
    case 'when': return rx.bufferWhen(policy[1])
    case 'pairwise': return rx.pairwise()
  }
}
export const windowD = <T, O = unknown>(...policy: BoundaryPolicy<O>): OperatorFunction<T, Observable<T>> => {
  switch (policy[0]) {
    case 'signal': return rx.window(policy[1])
    case 'count': return rx.windowCount(policy[1], policy[2])
    case 'time': return rx.windowTime(policy[1], policy[2], policy[3] ?? Infinity, policy[4] ?? rx.asyncScheduler)
    case 'toggle': return rx.windowToggle(policy[1], policy[2])
    case 'when': return rx.windowWhen(policy[1])
  }
}

// Singleton families already have the required parameterized native interface.
export const groupD: typeof rx.groupBy = rx.groupBy
export const expandD: typeof rx.expand = rx.expand
