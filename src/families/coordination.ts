import * as rx from 'rxjs'
import type { Observable, ObservableInput, ObservableInputTuple, ObservedValueOf, OperatorFunction } from 'rxjs'

export type FlattenMode = 'merge' | 'concat' | 'switch' | 'exhaust'
type Project<T, O> = (value: T, index: number) => O
export function flattenD<T, O extends ObservableInput<unknown>>(kind: 'merge', project: Project<T,O>, concurrent?: number): OperatorFunction<T, ObservedValueOf<O>>
export function flattenD<T, O extends ObservableInput<unknown>>(kind: Exclude<FlattenMode,'merge'>, project: Project<T,O>): OperatorFunction<T, ObservedValueOf<O>>
export function flattenD<T>(kind: 'mergeAll', concurrent?: number): OperatorFunction<ObservableInput<T>, T>
export function flattenD<T>(kind: 'concatAll' | 'switchAll' | 'exhaustAll'): OperatorFunction<ObservableInput<T>, T>
export function flattenD<T, O extends ObservableInput<unknown>>(kind: 'mergeTo', branch: O, concurrent?: number): OperatorFunction<T, ObservedValueOf<O>>
export function flattenD<T, O extends ObservableInput<unknown>>(kind: 'concatTo' | 'switchTo', branch: O): OperatorFunction<T, ObservedValueOf<O>>
export function flattenD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'merge': return rx.mergeMap(args[0], args[1])
    case 'concat': return rx.concatMap(args[0])
    case 'switch': return rx.switchMap(args[0])
    case 'exhaust': return rx.exhaustMap(args[0])
    case 'mergeAll': return rx.mergeAll(args[0])
    case 'concatAll': return rx.concatAll()
    case 'switchAll': return rx.switchAll()
    case 'exhaustAll': return rx.exhaustAll()
    case 'mergeTo': return rx.mergeMapTo(args[0], args[1])
    case 'concatTo': return rx.concatMapTo(args[0])
    case 'switchTo': return rx.switchMapTo(args[0])
    default: throw new TypeError('Unknown flattening policy')
  }
}

type Sources<A extends readonly unknown[]> = readonly [...ObservableInputTuple<A>]
type ObservedRecord<O extends Record<string, ObservableInput<unknown>>> = { [K in keyof O]: ObservedValueOf<O[K]> }
// Explicit static/pipeable modes avoid disguising different return topologies.
export function combineD<A extends readonly unknown[]>(kind: 'latest' | 'zip' | 'final', sources: Sources<A>): Observable<A>
export function combineD<O extends Record<string, ObservableInput<unknown>>>(kind: 'latest' | 'final', sources: O): Observable<ObservedRecord<O>>
export function combineD<T, A extends readonly unknown[]>(kind: 'latestWith' | 'zipWith' | 'primaryWith', ...sources: [...ObservableInputTuple<A>]): OperatorFunction<T, [T, ...A]>
export function combineD<T>(kind: 'latestAll' | 'zipAll'): OperatorFunction<ObservableInput<T>, T[]>
export function combineD<T, R>(kind: 'latestAll' | 'zipAll', projection: (...values: T[]) => R): OperatorFunction<ObservableInput<T>, R>
export function combineD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'latest': return rx.combineLatest(args[0])
    case 'zip': return rx.zip(args[0])
    case 'final': return rx.forkJoin(args[0])
    case 'latestWith': return rx.combineLatestWith(...args)
    case 'zipWith': return rx.zipWith(...args)
    case 'primaryWith': return rx.withLatestFrom(...args)
    case 'latestAll': return args.length ? rx.combineLatestAll(args[0]) : rx.combineLatestAll()
    case 'zipAll': return args.length ? rx.zipAll(args[0]) : rx.zipAll()
    default: throw new TypeError('Unknown coordination policy')
  }
}

export function forwardD<A extends readonly unknown[]>(kind: 'merge', sources: Sources<A>, concurrent?: number): Observable<A[number]>
export function forwardD<A extends readonly unknown[]>(kind: 'concat' | 'race', sources: Sources<A>): Observable<A[number]>
export function forwardD<T, A extends readonly unknown[]>(kind: 'mergeWith' | 'concatWith' | 'raceWith', ...sources: [...ObservableInputTuple<A>]): OperatorFunction<T, T | A[number]>
export function forwardD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'merge': return args[1] === undefined ? rx.merge(...args[0]) : rx.merge(...args[0], args[1])
    case 'concat': return rx.concat(...args[0])
    case 'race': return rx.race(...args[0])
    case 'mergeWith': return rx.mergeWith(...args)
    case 'concatWith': return rx.concatWith(...args)
    case 'raceWith': return rx.raceWith(...args)
    default: throw new TypeError('Unknown forwarding policy')
  }
}
