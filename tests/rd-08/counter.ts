// Original RD-08 experiment inspired by BioPhoton's dynamic UI exercise.
// Inject RxJS so the tests and the offline page run the same module.
import type { Observable } from 'rxjs'

export type CounterAction =
  | { kind: 'start' | 'pause' | 'reset' }
  | { kind: 'set' | 'period' | 'step', value: number }
  | { kind: 'direction', value: 'up' | 'down' }

export type Counter = Readonly<{
  count: number, running: boolean, period: number, step: number, direction: 'up' | 'down'
}>
const initialCounter: Counter = { count: 0, running: false, period: 1000, step: 1, direction: 'up' }

function updateCounter(s: Counter, a: CounterAction | { kind: 'tick' }): Counter {
  switch (a.kind) {
    case 'start': return s.running ? s : { ...s, running: true }
    case 'pause': return s.running ? { ...s, running: false } : s
    case 'reset': return initialCounter
    case 'direction': return s.direction === a.value ? s : { ...s, direction: a.value }
    case 'set': return Number.isSafeInteger(a.value) && a.value !== s.count ? { ...s, count: a.value } : s
    case 'step':
      return Number.isInteger(a.value) && a.value > 0 && a.value <= 100 && a.value !== s.step
        ? { ...s, step: a.value } : s
    case 'period':
      return Number.isInteger(a.value) && a.value > 0 && a.value <= 2147483647 && a.value !== s.period
        ? { ...s, period: a.value } : s
    case 'tick': {
      const count = s.count + (s.direction === 'up' ? s.step : -s.step)
      return Number.isSafeInteger(count) ? { ...s, count } : { ...s, running: false }
    }
  }
}

export function createCounter(
  rx: typeof import('rxjs'), actions$: Observable<CounterAction>, stop$: Observable<unknown>
): Observable<Counter> {
  return rx.defer(() => {
    const ticks = new rx.Subject<{ kind: 'tick' }>()
    return rx.merge(ticks, actions$).pipe(
      rx.scan(updateCounter, initialCounter),
      rx.startWith(initialCounter),
      rx.distinctUntilChanged(),
      // Both readers connect before state starts. Only a change of clock
      // configuration replaces the timer. Values and direction stay in scan.
      rx.connect(state$ => {
        const clock$ = state$.pipe(
          rx.map(s => s.running ? s.period : null),
          rx.distinctUntilChanged(),
          rx.switchMap(ms => ms === null ? rx.NEVER : rx.timer(ms, ms)),
          rx.tap(() => ticks.next({ kind: 'tick' })),
          rx.ignoreElements()
        )
        return rx.merge(clock$, state$)
      })
    )
  }).pipe(
    rx.takeUntil(stop$),
    rx.shareReplay({ bufferSize: 1, refCount: true })
  )
}
