// RD-06 • Experimental, deliberately smaller interfaces for the comparison.
// The public entry point remains src/index.ts. The tags select native RxJS 7.8.2 operators.
import * as rx from 'rxjs'

// -- Common
type Op<T, R = T> = rx.OperatorFunction<T, R>
type Signal = rx.ObservableInput<unknown>
type Predicate<T> = (value: T, index: number) => boolean

// -- TakeSkip
type SkipPolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>]
  | ['until', Signal]

type TakePolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>, inclusive?: boolean]
  | ['until', Signal]

export function takeD<T, S extends T>(
  kind: 'while', test: (x: T, i: number) => x is S, inclusive?: false
): Op<T, S>
export function takeD<T>(...p: TakePolicy<T>): Op<T>
export function takeD<T>(...p: TakePolicy<T>): Op<T> {
  switch (p[0]) {
    case 'count': return rx.take(p[1])
    case 'last': return rx.takeLast(p[1])
    case 'while': return rx.takeWhile(p[1], p[2])
    case 'until': return rx.takeUntil(p[1])
  }
}

export function skipD<T>(kind: 'while', test: Predicate<T>): Op<T>
export function skipD<T>(...p: SkipPolicy<T>): Op<T>
export function skipD<T>(...p: SkipPolicy<T>): Op<T> {
  switch (p[0]) {
    case 'count': return rx.skip(p[1])
    case 'last': return rx.skipLast(p[1])
    case 'while': return rx.skipWhile(p[1])
    case 'until': return rx.skipUntil(p[1])
  }
}

// -- Map
type Project<T, R> = (value: T, index: number) => R
type MapPolicy<T, R> = ['project', Project<T, R>] | ['constant', R]

export function mapD<T, R>(k: 'project', f: Project<T, R>): Op<T, R>
export function mapD<T, R>(k: 'constant', value: R): Op<T, R>
export function mapD<T, R>(...p: MapPolicy<T, R>): Op<T, R> {
  if (p[0] === 'project') return rx.map(p[1])
  const value = p[1]
  return rx.map(() => value)
}

// -- Distinct
type Compare<T> = (previous: T, current: T) => boolean
type DistinctPolicy<T, K> =
  | ['all', key?: (x: T) => K, flush?: Signal]
  | ['consecutive', same?: Compare<T>]

export function distinctD<T, K = T>(
  k: 'all', key?: (x: T) => K, flush?: Signal
): Op<T>
export function distinctD<T>(k: 'consecutive', same?: Compare<T>): Op<T>
export function distinctD<T, K>(...p: DistinctPolicy<T, K>): Op<T> {
  return p[0] === 'all' ? rx.distinct(p[1], p[2])
                        : rx.distinctUntilChanged(p[1])
}

// -- Aggregate
type Fold<T, A> = (state: A, value: T, index: number) => A
type AggregatePolicy<T, A> =
  | ['scan' | 'reduce', Fold<T, A>, seed: A]
  | ['array']

export function aggregateD<T, A>(
  k: 'scan' | 'reduce', f: Fold<T, A>, seed: A
): Op<T, A>
export function aggregateD<T>(k: 'array'): Op<T, T[]>
export function aggregateD<T, A>(...p: AggregatePolicy<T, A>): Op<T, A | T[]> {
  switch (p[0]) {
    case 'scan': return rx.scan(p[1], p[2])
    case 'reduce': return rx.reduce(p[1], p[2])
    case 'array': return rx.toArray()
  }
}

// -- Boundaries
type BoundaryPolicy =
  | ['count', size: number, stride?: number]
  | ['signal', close: Signal]
type BufferPolicy = BoundaryPolicy | ['pairwise']
type WindowPolicy = BoundaryPolicy

export function bufferD<T>(k: 'pairwise'): Op<T, [T, T]>
export function bufferD<T>(...p: BoundaryPolicy): Op<T, T[]>
export function bufferD<T>(...p: BufferPolicy): Op<T, T[]> {
  switch (p[0]) {
    case 'count': return rx.bufferCount(p[1], p[2])
    case 'signal': return rx.buffer(p[1])
    case 'pairwise': return rx.pairwise()
  }
}

export function windowD<T>(k: 'signal', close: Signal): Op<T, rx.Observable<T>>
export function windowD<T>(...p: WindowPolicy): Op<T, rx.Observable<T>>
export function windowD<T>(...p: WindowPolicy): Op<T, rx.Observable<T>> {
  return p[0] === 'count' ? rx.windowCount(p[1], p[2]) : rx.window(p[1])
}

// -- Flatten
type OneActive = 'concat' | 'switch' | 'exhaust'
type FlattenPolicy<T, O extends Signal> =
  | ['merge', Project<T, O>, limit?: number]
  | [OneActive, Project<T, O>]
type Flat<T, O extends Signal> = Op<T, rx.ObservedValueOf<O>>

export function flattenD<T, O extends Signal>(
  k: 'merge', f: Project<T, O>, limit?: number
): Flat<T, O>
export function flattenD<T, O extends Signal>(
  k: OneActive, f: Project<T, O>
): Flat<T, O>
export function flattenD<T, O extends Signal>(...p: FlattenPolicy<T, O>): Flat<T, O> {
  switch (p[0]) {
    case 'merge': return rx.mergeMap(p[1], p[2])
    case 'concat': return rx.concatMap(p[1])
    case 'switch': return rx.switchMap(p[1])
    case 'exhaust': return rx.exhaustMap(p[1])
  }
}

// -- Gate
type ClockGate = 'debounce' | 'audit' | 'throttle' | 'sample'
type GatePolicy =
  | [ClockGate, 'time', ms: number, clock?: rx.SchedulerLike]
  | ['sample', 'signal', tick: Signal]

export function gateD<T>(
  k: ClockGate, by: 'time', ms: number, clock?: rx.SchedulerLike
): Op<T>
export function gateD<T>(k: 'sample', by: 'signal', tick: Signal): Op<T>
export function gateD<T>(...p: GatePolicy): Op<T> {
  if (p[1] === 'signal') return rx.sample(p[2])
  switch (p[0]) {
    case 'debounce': return rx.debounceTime(p[2], p[3])
    case 'audit': return rx.auditTime(p[2], p[3])
    case 'throttle': return rx.throttleTime(p[2], p[3])
    case 'sample': return rx.sampleTime(p[2], p[3])
  }
}

// -- Passes
type RetryOptions = rx.RetryConfig & { count: number, resetOnSuccess?: false }
type RepeatOptions = rx.RepeatConfig & { count: number }
type RetryPolicy = ['count', number] | ['config', RetryOptions]
type RepeatPolicy = ['count', number] | ['config', RepeatOptions]

export function retryD<T>(k: 'count', retries: number): Op<T>
export function retryD<T>(k: 'config', options: RetryOptions): Op<T>
export function retryD<T>(...p: RetryPolicy): Op<T> {
  return rx.retry(p[0] === 'count' ? { count: p[1] } : p[1])
}

export function repeatD<T>(k: 'count', passes: number): Op<T>
export function repeatD<T>(k: 'config', options: RepeatOptions): Op<T>
export function repeatD<T>(...p: RepeatPolicy): Op<T> {
  return rx.repeat(p[1])
}

// -- Share
type Replay = { bufferSize: number, refCount: boolean }
type SharePolicy = ['live'] | ['replay', Replay]

export function shareD<T>(k: 'live'): Op<T>
export function shareD<T>(k: 'replay', options: Replay): Op<T>
export function shareD<T>(...p: SharePolicy): Op<T> {
  return p[0] === 'live' ? rx.share() : rx.shareReplay(p[1])
}
