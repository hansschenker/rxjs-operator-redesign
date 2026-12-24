import * as rx from 'rxjs'
import type { Observable, ObservableInput, ObservedValueOf, SchedulerLike, TimestampProvider, Unsubscribable } from 'rxjs'

// Public overloads retain result types. Callback adaptation returns a factory.
export function fromD<O extends ObservableInput<unknown>>(kind: 'input', input: O, scheduler?: SchedulerLike): Observable<ObservedValueOf<O>>
export function fromD<O extends ObservableInput<unknown>>(kind: 'scheduled', input: O, scheduler: SchedulerLike): Observable<ObservedValueOf<O>>
export function fromD<T>(kind: 'event', target: EventTarget, name: string, options?: AddEventListenerOptions): Observable<T>
export function fromD<T>(kind: 'pattern', add: Parameters<typeof rx.fromEventPattern<T>>[0], remove?: Parameters<typeof rx.fromEventPattern<T>>[1], project?: Parameters<typeof rx.fromEventPattern<T>>[2]): Observable<T>
export function fromD<O extends Record<string, unknown>>(kind: 'pairs', source: O, scheduler?: SchedulerLike): Observable<[keyof O, O[keyof O]]>
export function fromD<A extends readonly unknown[], R extends readonly unknown[]>(kind: 'callback', fn: (...args: [...A, (...values: R) => void]) => void, scheduler?: SchedulerLike): (...args: A) => Observable<R extends [] ? void : R extends [unknown] ? R[0] : R>
export function fromD<A extends readonly unknown[], R extends readonly unknown[]>(kind: 'nodeCallback', fn: (...args: [...A, (error: any, ...values: R) => void]) => void, scheduler?: SchedulerLike): (...args: A) => Observable<R extends [] ? void : R extends [unknown] ? R[0] : R>
export function fromD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'input': return rx.from(args[0], args[1])
    case 'scheduled': {
      if (!args[1]) throw new TypeError('scheduled requires a scheduler')
      return rx.scheduled(args[0], args[1])
    }
    case 'event': return args[2] === undefined ? rx.fromEvent(args[0], args[1]) : rx.fromEvent(args[0], args[1], args[2])
    case 'pattern': return rx.fromEventPattern(args[0], args[1], args[2])
    case 'pairs': return rx.pairs(args[0], args[1])
    case 'callback': return rx.bindCallback(args[0], args[1])
    case 'nodeCallback': return rx.bindNodeCallback(args[0], args[1])
    default: throw new TypeError('Unknown source policy')
  }
}

export function generateD<A extends readonly unknown[]>(kind: 'values', ...values: A): Observable<A[number]>
export function generateD(kind: 'range', start: number, count?: number, scheduler?: SchedulerLike): Observable<number>
export function generateD<S>(kind: 'state', seed: S, condition: (state: S) => boolean, iterate: (state: S) => S): Observable<S>
export function generateD<S, T>(kind: 'state', seed: S, condition: (state: S) => boolean, iterate: (state: S) => S, project: (state: S) => T, scheduler?: SchedulerLike): Observable<T>
export function generateD(kind: string, ...args: any[]): Observable<any> {
  switch (kind) {
    case 'values': return rx.of(...args)
    case 'range': return rx.range(args[0], args[1], args[2])
    case 'state': return args.length === 3
      ? rx.generate(args[0], args[1], args[2])
      : rx.generate(args[0], args[1], args[2], args[3], args[4])
    default: throw new TypeError('Unknown generation policy')
  }
}

export function clockD(kind: 'once', due: number | Date, scheduler?: SchedulerLike): Observable<0>
export function clockD(kind: 'periodic', period?: number, scheduler?: SchedulerLike): Observable<number>
export function clockD(kind: 'after', due: number | Date, period: number, scheduler?: SchedulerLike): Observable<number>
export function clockD(kind: 'frames', provider?: TimestampProvider): ReturnType<typeof rx.animationFrames>
export function clockD(kind: string, ...args: any[]): Observable<unknown> {
  switch (kind) {
    case 'once': return rx.timer(args[0], args[1])
    case 'periodic': return rx.interval(args[0], args[1])
    case 'after': return rx.timer(args[0], args[1], args[2])
    case 'frames': return rx.animationFrames(args[0])
    default: throw new TypeError('Unknown clock policy')
  }
}

export function sourceD<O extends ObservableInput<unknown>>(kind: 'defer', factory: () => O): Observable<ObservedValueOf<O>>
export function sourceD<T, F>(kind: 'if', condition: () => boolean, yes: ObservableInput<T>, no: ObservableInput<F>): Observable<T | F>
export function sourceD<O extends ObservableInput<unknown>>(kind: 'using', resource: () => Unsubscribable | void, factory: (resource: Unsubscribable | void) => O | void): Observable<ObservedValueOf<O>>
export function sourceD(kind: string, ...args: any[]): Observable<unknown> {
  switch (kind) {
    case 'defer': return rx.defer(args[0])
    case 'if': return rx.iif(args[0], args[1], args[2])
    case 'using': return rx.using(args[0], args[1])
    default: throw new TypeError('Unknown source policy')
  }
}

export type EmptyPolicy = ['complete', scheduler?: SchedulerLike] | ['never'] | ['error', factory: () => unknown]
export const emptyD = (...policy: EmptyPolicy): Observable<never> => {
  switch (policy[0]) {
    case 'complete': return rx.empty(policy[1])
    case 'never': return rx.NEVER
    case 'error': return rx.throwError(policy[1])
  }
}
