import { deepStrictEqual as eq, fail, ok } from 'node:assert/strict'
import { test } from 'node:test'
import {
  BehaviorSubject, combineLatest, defer, finalize, map, NEVER, of, Subject,
  throwError, TimeoutError, withLatestFrom
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { filterD, timeoutD } from '../../dist/index.js'
import { snakeMoves, type Direction } from './snake.js'
import { pageViews, type Direction as Navigation, type Query, type QueryAction, type View } from './pagination.js'

test('RD-08 · The same sensor produces two meanings of silence', () => {
  const clock = new TestScheduler(eq)
  const outcomes: [string, number][] = []
  clock.run(({ cold }) => {
    // Invalid reading every second, followed by normal completion at 6 seconds.
    const readings$ = cold<number>('1s x 999ms x 999ms x 999ms x 999ms x 999ms |', { x: -1 })
    const valid = filterD('predicate', (n: number) => n >= 0)
    const deadline = timeoutD<number>('time', 5000)
    readings$.pipe(deadline, valid).subscribe({
      next: () => fail('invalid reading passed'), error: fail,
      complete: () => outcomes.push(['sensor completed', clock.frame])
    })
    readings$.pipe(valid, deadline).subscribe({
      next: () => fail('invalid reading passed'),
      error: err => outcomes.push([err instanceof TimeoutError ? 'valid reading timed out' : 'unexpected', clock.frame])
    })
  })
  eq(outcomes, [['valid reading timed out', 5000], ['sensor completed', 6000]])
})

test('UC-01 · Right, then Up and Left before one tick. Sampling the last key would reverse', () => {
  new TestScheduler(eq).run(({ cold, expectObservable, expectSubscriptions }) => {
    const keys = { u: 'up', l: 'left' } as const
    const keys$ = cold<Direction>('-ul---l-----', keys)
    const ticks$ = cold('----t---t---t')
    const stop$ = cold('----------s')
    expectObservable(snakeMoves(keys$, ticks$, stop$)).toBe('----a---b-|', {
      a: { x: 0, y: -1, heading: 'up' }, b: { x: -1, y: -1, heading: 'left' }
    })
    for (const input of [keys$, ticks$, stop$]) expectSubscriptions(input.subscriptions).toBe('^---------!')

    const latest$ = cold('----t|').pipe(withLatestFrom(cold('-ul', keys)), map(([, key]) => key))
    expectObservable(latest$).toBe('----l|', keys)
  })
})

test('UC-01 · Invalid and repeated keys leave the turn available. No second turn is queued', () => {
  new TestScheduler(eq).run(({ cold, expectObservable }) => {
    const keys$ = cold<Direction>('-lrul---', { l: 'left', r: 'right', u: 'up' })
    expectObservable(snakeMoves(keys$, cold('t----t-t'), cold('--------s'))).toBe('a----b-c|', {
      a: { x: 1, y: 0, heading: 'right' }, b: { x: 1, y: -1, heading: 'up' },
      c: { x: 1, y: -2, heading: 'up' }
    })
  })
})

const initial: Query = { page: 7, pageSize: 10, filter: 'all', sort: 'asc' }

test('UC-02 · Updating two independent controls exposes an intermediate query', () => {
  const filter$ = new BehaviorSubject('all')
  const page$ = new BehaviorSubject(7)
  const pairs: [string, number][] = []
  const sub = combineLatest([filter$, page$]).subscribe(pair => pairs.push(pair))
  filter$.next('pear')
  page$.next(1)
  sub.unsubscribe()
  eq(pairs, [['all', 7], ['pear', 7], ['pear', 1]])
})

test('UC-02 · One filter edit cancels page 7, requests page 1 once and excludes the late reply', () => {
  const calls: Query[] = []
  const changed = { ...initial, page: 1, filter: 'pear' }
  new TestScheduler(eq).run(({ hot, cold, expectObservable, expectSubscriptions }) => {
    const actions$ = hot<QueryAction>('--f-f-----', { f: { kind: 'filter', value: 'pear' } })
    // This producer still sends the obsolete result at frame 8 after we disconnect.
    const old$ = hot('--------o|', { o: { rows: ['stale'], total: 103 } })
    const page = { rows: ['pear'], total: 1 }
    const fresh$ = cold('--p|', { p: page })
    const views$ = pageViews(actions$, initial, q => {
      calls.push(q)
      return q.page === 7 ? old$ : fresh$
    }, hot('----------s'))
    expectObservable(views$).toBe('a-b-c-----|', {
      a: { kind: 'loading', query: initial },
      b: { kind: 'loading', query: changed },
      c: { kind: 'ready', query: changed, page }
    })
    expectSubscriptions(old$.subscriptions).toBe('^-!')
    expectSubscriptions(fresh$.subscriptions).toBe('--^--!')
    expectSubscriptions(actions$.subscriptions).toBe('^---------!')
  })
  eq(calls, [initial, changed])
})

// Simulated server counts matching rows before slicing the requested page.
function table(total: number) {
  const all = Array.from({ length: total }, (_, i) => i + 1)
  const actions$ = new Subject<QueryAction>()
  const calls: Query[] = []
  const views: View<number>[] = []
  const sub = pageViews(actions$, { ...initial, page: 1, pageSize: 25 }, q => {
    calls.push(q)
    const matching = q.filter === 'even' ? all.filter(n => n % 2 === 0) : [...all]
    if (q.sort === 'desc') matching.reverse()
    const start = (q.page - 1) * q.pageSize
    return of({ rows: matching.slice(start, start + q.pageSize), total: matching.length })
  }, NEVER).subscribe(view => views.push(view))
  function ready() {
    const view = views.at(-1)
    ok(view?.kind === 'ready')
    return view
  }
  const move = (direction: Navigation, from = ready()) => actions$.next({ kind: 'move', direction, from })
  return { actions$, calls, sub, ready, move }
}

test('UC-02 · First, backward, forward, last, page size and the filtered server total', () => {
  const { actions$, calls, sub, ready, move } = table(103)
  const first = ready()
  move('backward')
  move('first')
  move('forward')
  move('last', first) // stale control
  move('last')
  eq(ready().page.rows, [101, 102, 103])
  move('forward')
  move('last')
  move('backward')
  move('first')
  eq(calls.map(q => q.page), [1, 2, 5, 4, 1])

  move('last')
  for (const value of [25, 0, -1, 2.5, 50]) actions$.next({ kind: 'pageSize', value })
  eq(calls.slice(5).map(q => [q.page, q.pageSize]), [[5, 25], [1, 50]])
  move('last')
  eq(ready().query.page, 3)
  actions$.next({ kind: 'sort', value: 'desc' })
  eq(ready().query.page, 1)
  move('last')
  actions$.next({ kind: 'filter', value: 'even' })
  eq(ready().query, { page: 1, pageSize: 50, filter: 'even', sort: 'desc' })
  eq(ready().page.total, 51)
  move('last')
  eq(ready().query.page, 2)
  eq(ready().page.rows, [2])
  sub.unsubscribe()
})

test('UC-02 · Empty, single and exactly full pages have no extra last page', () => {
  for (const [total, last] of [[0, 1], [1, 1], [25, 1], [50, 2]]) {
    const { sub, move, calls, ready } = table(total)
    move('last')
    move('forward')
    eq(ready().query.page, last)
    eq(calls.length, last === 1 ? 1 : 2)
    sub.unsubscribe()
  }
})

test('UC-02 · Immediate Forward from a synchronous first reply reaches the action subscription', () => {
  const actions$ = new Subject<QueryAction>()
  const seen: number[] = []
  const sub = pageViews(actions$, { ...initial, page: 1 }, () => of({ rows: [], total: 20 }), NEVER)
    .subscribe(view => {
      if (view.kind !== 'ready') return
      seen.push(view.query.page)
      if (view.query.page === 1) actions$.next({ kind: 'move', direction: 'forward', from: view })
    })
  eq(seen, [1, 2])
  sub.unsubscribe()
})

test('UC-02 · A shrinking total disables Forward. Last requests the new boundary explicitly', () => {
  const actions$ = new Subject<QueryAction>()
  const seen: View<number>[] = []
  const sub = pageViews(actions$, { ...initial, page: 5, pageSize: 25 },
    () => of({ rows: [], total: 40 }), NEVER).subscribe(view => seen.push(view))
  const from = seen.at(-1)
  ok(from?.kind === 'ready')
  actions$.next({ kind: 'move', direction: 'forward', from })
  eq(seen.length, 2)
  actions$.next({ kind: 'move', direction: 'last', from })
  eq(seen.filter(v => v.kind === 'loading').map(v => v.query.page), [5, 2])
  sub.unsubscribe()
})

test('UC-02 · A thrown factory or failed Branch leaves the controls connected', () => {
  const actions$ = new Subject<QueryAction>()
  const views: View<string>[] = []
  const sub = pageViews(actions$, initial, q => {
    if (q.filter === 'all') throw new Error('factory')
    if (q.filter === 'offline') return throwError(() => new Error('offline'))
    return of({ rows: [q.filter], total: 1 })
  }, NEVER).subscribe(view => views.push(view))
  actions$.next({ kind: 'filter', value: 'offline' })
  actions$.next({ kind: 'filter', value: 'online' })
  eq(views.map(v => v.kind), ['loading', 'failure', 'loading', 'failure', 'loading', 'ready'])
  eq(views.at(-1)?.query.filter, 'online')
  sub.unsubscribe()
})

test('UC-02 · Two views share one request. The final disconnect or Stop cancels it', () => {
  for (const byStop of [false, true]) {
    const stop$ = new Subject<void>()
    const log: string[] = []
    const views$ = pageViews(NEVER, initial, () => defer(() => {
      log.push('start')
      return NEVER.pipe(finalize(() => log.push('cancel')))
    }), stop$)
    eq(log.length, 0)
    const first = views$.subscribe()
    const second = views$.subscribe(view => log.push(view.kind))
    first.unsubscribe()
    eq(log, ['start', 'loading'])
    if (byStop) stop$.next()
    else second.unsubscribe()
    eq(second.closed, true)
    eq(log, ['start', 'loading', 'cancel'])
  }
})
