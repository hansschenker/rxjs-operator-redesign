import { test } from 'node:test'
import { deepStrictEqual as eq } from 'node:assert/strict'
import { NEVER, distinctUntilChanged, map, switchMap, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createCounter, type CounterAction } from './counter.js'

test('Counter · Changing period waits a full period. Step, set and direction preserve the next tick', () => {
  const clock = new TestScheduler(eq)
  const counts: [number, number][] = []
  clock.run(({ hot, expectSubscriptions }) => {
    const actions$ = hot<CounterAction>('as--b-d--vu---p----s-----r--', {
      a: { kind: 'period', value: 5 }, s: { kind: 'start' },
      b: { kind: 'period', value: 4 }, d: { kind: 'step', value: 3 },
      u: { kind: 'direction', value: 'down' }, v: { kind: 'set', value: 20 },
      p: { kind: 'pause' }, r: { kind: 'reset' }
    })
    const stop$ = hot('---------------------------x')
    createCounter(actions$, stop$).pipe(
      map(state => state.count),
      distinctUntilChanged()
    ).subscribe(n => counts.push([clock.frame, n]))
    expectSubscriptions(actions$.subscriptions).toBe('^--------------------------!')
  })
  eq(counts, [[0, 0], [8, 3], [9, 20], [12, 17], [23, 14], [25, 0]])
})

test('Counter · Both consumers share one clock. Final disconnect releases the controls', () => {
  new TestScheduler(eq).run(({ hot, expectObservable, expectSubscriptions }) => {
    const input$ = hot<CounterAction>('as-x--y-----', {
      a: { kind: 'period', value: 3 }, s: { kind: 'start' },
      x: { kind: 'period', value: 0 }, y: { kind: 'step', value: -1 }
    })
    const count$ = createCounter(input$, NEVER).pipe(
      map(state => state.count),
      distinctUntilChanged()
    )
    expectObservable(count$, '^-------!').toBe('a---b--c', { a: 0, b: 1, c: 2 })
    expectObservable(count$, '-----^------!').toBe('-----b-c--d', { b: 1, c: 2, d: 3 })
    expectSubscriptions(input$.subscriptions).toBe('^-----------!')
  })
})

test('Counter · An immediate first tick and a full first period give different counts', () => {
  new TestScheduler(eq).run(({ hot, expectObservable }) => {
    const period$ = hot('-a--b-----', { a: 5, b: 4 })
    const immediate$ = period$.pipe(
      switchMap(ms => timer(0, ms))
    )
    const afterPeriod$ = period$.pipe(
      switchMap(ms => timer(ms, ms))
    )
    expectObservable(immediate$, '^--------!').toBe('-x--x---y', { x: 0, y: 1 })
    expectObservable(afterPeriod$, '^--------!').toBe('--------x', { x: 0 })
  })
})
