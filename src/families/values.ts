import * as rx from 'rxjs'
import type { Observable, ObservableInput, OperatorFunction, MonoTypeOperatorFunction } from 'rxjs'

type Predicate<T> = (value: T, index: number) => boolean
type Query<T> = (value: T, index: number, source: Observable<T>) => boolean
type Compare<T> = (a: T, b: T) => boolean

export function mapD<T, R>(kind: 'project', project: (value: T, index: number) => R): OperatorFunction<T, R>
export function mapD<T, R>(kind: 'constant', value: R): OperatorFunction<T, R>
export function mapD<T, K extends keyof T>(kind: 'key', key: K): OperatorFunction<T, T[K] | undefined>
export function mapD<T>(kind: 'path', ...keys: [string, ...string[]]): OperatorFunction<T, unknown>
export function mapD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'project': return rx.map(args[0])
    case 'constant': return rx.mapTo(args[0])
    case 'key': case 'path': return rx.pluck(...args as [string, ...string[]])
    default: throw new TypeError('Unknown projection policy')
  }
}
export function filterD<T, S extends T>(kind: 'predicate', predicate: (value: T, index: number) => value is S): OperatorFunction<T, S>
export function filterD<T>(kind: 'predicate', predicate: Predicate<T>): MonoTypeOperatorFunction<T>
export function filterD<T>(kind: 'none'): OperatorFunction<T, never>
export function filterD<T, S extends T>(kind: 'partition', source: ObservableInput<T>, predicate: (value: T, index: number) => value is S): [Observable<S>, Observable<Exclude<T, S>>]
export function filterD<T>(kind: 'partition', source: ObservableInput<T>, predicate: Predicate<T>): [Observable<T>, Observable<T>]
export function filterD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'predicate': return rx.filter(args[0])
    case 'none': return rx.ignoreElements()
    case 'partition': return rx.partition(args[0], args[1])
    default: throw new TypeError('Unknown filter policy')
  }
}
export function distinctD<T, K = T>(kind: 'all', key?: (value: T) => K, flushes?: ObservableInput<unknown>): MonoTypeOperatorFunction<T>
export function distinctD<T>(kind: 'consecutive', compare?: Compare<T>): MonoTypeOperatorFunction<T>
export function distinctD<T, K>(kind: 'consecutive', compare: Compare<K>, key: (value: T) => K): MonoTypeOperatorFunction<T>
export function distinctD<T, K extends keyof T>(kind: 'key', key: K, compare?: Compare<T[K]>): MonoTypeOperatorFunction<T>
export function distinctD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'all': return rx.distinct(args[0], args[1])
    case 'consecutive': return args.length > 1 ? rx.distinctUntilChanged(args[0], args[1]) : rx.distinctUntilChanged(args[0])
    case 'key': return args[1] === undefined ? rx.distinctUntilKeyChanged<Record<PropertyKey, unknown>>(args[0]) : rx.distinctUntilKeyChanged<Record<PropertyKey, unknown>, PropertyKey>(args[0], args[1])
    default: throw new TypeError('Unknown distinct policy')
  }
}

export function quantifyD<T>(kind: 'every', predicate: Query<T>): OperatorFunction<T, boolean>
export function quantifyD<T, S extends T>(kind: 'find', predicate: (value: T, index: number, source: Observable<T>) => value is S): OperatorFunction<T, S | undefined>
export function quantifyD<T>(kind: 'find', predicate: Query<T>): OperatorFunction<T, T | undefined>
export function quantifyD<T>(kind: 'findIndex', predicate: Query<T>): OperatorFunction<T, number>
export function quantifyD<T>(kind: 'empty'): OperatorFunction<T, boolean>
export function quantifyD<T>(kind: 'single', predicate?: Query<T>): MonoTypeOperatorFunction<T>
export function quantifyD<T>(kind: 'equal', source: ObservableInput<T>, comparator?: Compare<T>): OperatorFunction<T, boolean>
export function quantifyD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'every': return rx.every(args[0])
    case 'find': return rx.find(args[0])
    case 'findIndex': return rx.findIndex(args[0])
    case 'empty': return rx.isEmpty()
    case 'single': return rx.single(args[0])
    case 'equal': return rx.sequenceEqual(args[0], args[1])
    default: throw new TypeError('Unknown query policy')
  }
}

export type FoldMode = 'scan' | 'reduce'
export function aggregateD<T, A>(kind: FoldMode, accumulator: (state: A, value: T, index: number) => A, seed: A): OperatorFunction<T, A>
export function aggregateD<T, A = T>(kind: FoldMode, accumulator: (state: T | A, value: T, index: number) => A): OperatorFunction<T, T | A>
export function aggregateD<T>(kind: 'count', predicate?: Predicate<T>): OperatorFunction<T, number>
export function aggregateD<T>(kind: 'min' | 'max', compare?: (a: T, b: T) => number): MonoTypeOperatorFunction<T>
export function aggregateD<T>(kind: 'array'): OperatorFunction<T, T[]>
export function aggregateD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'scan': return args.length === 2 ? rx.scan(args[0], args[1]) : rx.scan(args[0])
    case 'reduce': return args.length === 2 ? rx.reduce(args[0], args[1]) : rx.reduce(args[0])
    case 'count': return rx.count(args[0])
    case 'min': return rx.min(args[0])
    case 'max': return rx.max(args[0])
    case 'array': return rx.toArray()
    default: throw new TypeError('Unknown aggregation policy')
  }
}

export type ScanPolicy<T, S> =
  | ['merge', (state: S, value: T, index: number) => ObservableInput<S>, S, concurrent?: number]
  | ['switch', (state: S, value: T, index: number) => ObservableInput<S>, S]
export const scanD = <T, S>(...policy: ScanPolicy<T, S>): OperatorFunction<T, S> => {
  switch (policy[0]) {
    case 'merge': return rx.mergeScan(policy[1], policy[2], policy[3])
    case 'switch': return rx.switchScan(policy[1], policy[2])
  }
}
