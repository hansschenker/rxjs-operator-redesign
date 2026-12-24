import * as rx from 'rxjs'
import type { Connectable, ConnectableObservable, ConnectConfig, MonoTypeOperatorFunction, Observable, ObservableInput, ObservedValueOf, OperatorFunction, SchedulerLike, ShareConfig, ShareReplayConfig, Subject, SubjectLike, TimestampProvider, UnaryFunction } from 'rxjs'

type LegacyConnection<T> = UnaryFunction<Observable<T>, ConnectableObservable<T>>
type Connector<T> = { connector: () => SubjectLike<T>; resetOnDisconnect?: boolean }
type SubjectFactory<T> = Subject<T> | (() => Subject<T>)
export function publishD<T>(kind: 'plain' | 'last'): LegacyConnection<T>
export function publishD<T>(kind: 'behavior', seed: T): LegacyConnection<T>
export function publishD<T>(kind: 'replay', bufferSize?: number, windowTime?: number, provider?: TimestampProvider): LegacyConnection<T>
export function publishD<T>(kind: 'multicast', connector: SubjectFactory<T>): LegacyConnection<T>
export function publishD<T, O extends ObservableInput<unknown>>(kind: 'scoped', selector: (shared: Observable<T>) => O, config?: ConnectConfig<T>): OperatorFunction<T, ObservedValueOf<O>>
export function publishD<T, O extends ObservableInput<unknown>>(kind: 'select', selector: (shared: Observable<T>) => O): OperatorFunction<T, ObservedValueOf<O>>
export function publishD<T>(kind: 'manual', source: ObservableInput<T>, config?: Connector<T>): Connectable<T>
export function publishD(kind: string, ...args: any[]): any {
  switch (kind) {
    case 'plain': return rx.publish()
    case 'last': return rx.publishLast()
    case 'behavior': return rx.publishBehavior(args[0])
    case 'replay': return rx.publishReplay(args[0], args[1], args[2])
    case 'multicast': return rx.multicast(args[0])
    case 'scoped': return rx.connect(args[0], args[1])
    case 'select': return rx.publish(args[0])
    case 'manual': return rx.connectable(args[0], args[1])
    default: throw new TypeError('Unknown publishing policy')
  }
}
export type SharePolicy<T> =
  | ['live', config?: ShareConfig<T>]
  | ['replay', config: ShareReplayConfig]
  | ['replay', bufferSize?: number, windowTime?: number, scheduler?: SchedulerLike]
  | ['refCount']
export const shareD = <T>(...policy: SharePolicy<T>): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'live': return rx.share(policy[1] ?? {})
    case 'replay': return typeof policy[1] === 'object' ? rx.shareReplay(policy[1]) : rx.shareReplay(policy[1], policy[2], policy[3])
    case 'refCount': return rx.refCount()
  }
}
