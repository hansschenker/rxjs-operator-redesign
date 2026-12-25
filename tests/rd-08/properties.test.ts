import { deepStrictEqual as eq } from 'node:assert/strict'
import { test } from 'node:test'
import * as fc from 'fast-check'
import { Subject } from 'rxjs'
import { snakeMoves, type Direction, type Move } from './snake.js'
import { queries, type Query, type QueryAction, type Direction as Navigation } from './pagination.js'

const seed = Number(process.env.FC_SEED ?? 20261225)
const numRuns = Number(process.env.FC_RUNS ?? 100)
if (!Number.isSafeInteger(seed) || !Number.isSafeInteger(numRuns) || numRuns < 1) {
  throw new RangeError('Use an integer FC_SEED and a positive integer FC_RUNS')
}
const options = { seed, numRuns, path: process.env.FC_PATH }

// The oracle sees a whole interval at once. Perpendicular unit vectors have a zero dot product.
const step: Record<Direction, readonly [number, number]> = {
  up: [0, -1], down: [0, 1], left: [-1, 0], right: [1, 0]
}

function nextMove(previous: Move, keys: Direction[]): Move {
  const [x, y] = step[previous.heading]
  const heading = keys.find(key => {
    const [dx, dy] = step[key]
    return x * dx + y * dy === 0
  }) ?? previous.heading
  const [dx, dy] = step[heading]
  return { x: previous.x + dx, y: previous.y + dy, heading }
}

test('RD-08 · Snake moves once per tick using the first perpendicular key since the last tick', () => {
  const keys = fc.array(fc.constantFrom<Direction>('up', 'down', 'left', 'right'), { maxLength: 8 })
  fc.assert(fc.property(fc.array(keys, { maxLength: 24 }), keys, (intervals, pending) => {
    const keys$ = new Subject<Direction>()
    const ticks$ = new Subject<void>()
    const stop$ = new Subject<void>()
    const moves: Move[] = []
    const errors: unknown[] = []
    let completed = 0
    snakeMoves(keys$, ticks$, stop$).subscribe({
      next: move => moves.push(move),
      error: error => errors.push(error),
      complete: () => completed++
    })

    let expected: Move = { x: 0, y: 0, heading: 'right' }
    eq(moves, [])
    intervals.forEach((group, index) => {
      group.forEach(key => keys$.next(key))
      eq(moves.length, index)
      ticks$.next()
      expected = nextMove(expected, group)
      eq(moves.length, index + 1)
      eq(moves[index], expected)
    })

    pending.forEach(key => keys$.next(key))
    eq(completed, 0)
    stop$.next()
    eq(completed, 1)
    keys$.next('up')
    ticks$.next()
    eq(moves.length, intervals.length)
    eq(errors, [])
  }), options)
})

test('RD-08 · Each edit or navigation changes the complete query at most once', () => {
  const filter = fc.constantFrom('', 'apple', 'pear')
  const pageSize = fc.constantFrom(5, 10, 25)
  const sort = fc.constantFrom<'asc' | 'desc'>('asc', 'desc')
  const instruction = fc.oneof(
    fc.record({ kind: fc.constant('filter' as const), value: filter }),
    fc.record({ kind: fc.constant('pageSize' as const), value: pageSize }),
    fc.record({ kind: fc.constant('sort' as const), value: sort }),
    fc.record({ kind: fc.constant('move' as const),
      direction: fc.constantFrom<Navigation>('forward', 'backward', 'first', 'last') })
  )
  const settings = fc.record({ filter, pageSize, sort, total: fc.integer({ min: 0, max: 250 }) })
  fc.assert(fc.property(settings, fc.array(instruction, { maxLength: 40 }), (config, history) => {
    const { total, ...fields } = config
    const initial = { ...fields, page: 1 }
    const actions$ = new Subject<QueryAction>()
    const seen: Query[] = []
    const errors: unknown[] = []
    const subscription = queries(actions$, initial).subscribe({
      next: query => seen.push(query),
      error: error => errors.push(error)
    })
    eq(seen, [initial])

    // A fixed server total isolates navigation and page size. Enumerate valid
    // page starts independently instead of repeating the reducer's ceiling formula.
    for (const action of history) {
      const query: Query = seen[seen.length - 1]
      const before: Query = { ...query }
      const count: number = seen.length
      if (action.kind === 'move') {
        const starts = [0]
        for (let i = before.pageSize; i < total; i += before.pageSize) starts.push(i)
        const from = { kind: 'ready' as const, query, page: { rows: [], total } }
        actions$.next({ ...action, from })
        const pages = starts.map((_, i) => i + 1)
        const target: number = {
          first: pages[0], backward: pages[before.page - 2],
          forward: pages[before.page], last: pages[pages.length - 1]
        }[action.direction] ?? before.page
        eq(seen.length - count, Number(target !== before.page))
        eq(seen[seen.length - 1], { ...before, page: target })
      } else {
        const changed = before[action.kind] !== action.value
        actions$.next(action)
        eq(seen.length - count, Number(changed))
        const after: Query = seen[seen.length - 1]
        eq(after[action.kind], action.value)
        for (const field of ['filter', 'pageSize', 'sort'] as const) {
          if (field !== action.kind) eq(after[field], before[field])
        }
        eq(after.page, changed ? 1 : before.page)
      }
      eq(query, before) // a later action must never mutate an earlier snapshot
    }
    eq(errors, [])
    subscription.unsubscribe()
  }), options)
})
