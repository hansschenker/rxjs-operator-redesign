// Original RD-08 experiment inspired by BioPhoton's dynamic UI exercise.
import {
  NEVER, Subject, connect, defer, distinctUntilChanged, ignoreElements,
  map, merge, scan, shareReplay, startWith, switchMap, takeUntil, tap, timer,
  type Observable
} from 'rxjs'

export type CounterAction =
  | { kind: 'start' | 'pause' | 'reset' }
  | { kind: 'set' | 'period' | 'step', value: number }
  | { kind: 'direction', value: 'up' | 'down' }

type Tick = { kind: 'tick' }

export type Counter = Readonly<{
  count: number
  running: boolean
  period: number
  step: number
  direction: 'up' | 'down'
}>

const initialCounter: Counter = {
  count: 0,
  running: false,
  period: 1000,
  step: 1,
  direction: 'up'
}

function updateCounter(state: Counter, action: CounterAction | Tick): Counter {
  switch (action.kind) {
    case 'start':
      return state.running ? state : { ...state, running: true }

    case 'pause':
      return state.running ? { ...state, running: false } : state

    case 'reset':
      return initialCounter

    case 'direction':
      return action.value === state.direction ? state : { ...state, direction: action.value }

    case 'set':
      return Number.isSafeInteger(action.value) && action.value !== state.count
        ? { ...state, count: action.value }
        : state

    case 'step': {
      const step = action.value
      if (!Number.isInteger(step) || step < 1 || step > 100) return state
      return step === state.step ? state : { ...state, step }
    }

    case 'period': {
      const period = action.value
      if (!Number.isInteger(period) || period < 1 || period > 2_147_483_647) return state
      return period === state.period ? state : { ...state, period }
    }

    case 'tick': {
      const change = state.direction === 'up' ? state.step : -state.step
      const count = state.count + change
      return Number.isSafeInteger(count) ? { ...state, count } : { ...state, running: false }
    }
  }
}

export function createCounter(
  actions$: Observable<CounterAction>,
  stop$: Observable<unknown>
): Observable<Counter> {
  return defer(() => {
    const ticks$ = new Subject<Tick>()

    const model$ = merge(ticks$, actions$).pipe(
      scan(updateCounter, initialCounter),
      startWith(initialCounter),
      distinctUntilChanged()
    )

    // Connect both readers before the initial state arrives.
    return model$.pipe(
      connect(state$ => {
        const clock$ = state$.pipe(
          map(state => state.running ? state.period : null),
          distinctUntilChanged(),
          switchMap(period => period === null ? NEVER : timer(period, period)),
          tap(() => ticks$.next({ kind: 'tick' })),
          ignoreElements()
        )

        return merge(clock$, state$)
      })
    )
  }).pipe(
    takeUntil(stop$),
    shareReplay({ bufferSize: 1, refCount: true })
  )
}
