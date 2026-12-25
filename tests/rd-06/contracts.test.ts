// RD-06 • QuickCheck-style laws for 12 families, shared by both implementations.
import { describe, test } from 'node:test'
import { deepStrictEqual as eq } from 'node:assert/strict'
import * as fc from 'fast-check'
import * as rx from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import * as rd05 from '../../dist/index.js'
import * as proposal from './proposal.js'

type Op<T, R = T> = rx.OperatorFunction<T, R>

const seed = Number(process.env.FC_SEED ?? 20261225)
const numRuns = Number(process.env.FC_RUNS ?? 100)
if (!Number.isSafeInteger(seed) || !Number.isSafeInteger(numRuns) || numRuns < 1) {
  throw new RangeError('Use an integer FC_SEED and a positive integer FC_RUNS')
}

// Replaying a shrinking path only makes sense for the specific failing property.
function check<Ts extends [unknown, ...unknown[]]>(name: string, law: fc.IProperty<Ts>) {
  test(name, () => {
    fc.assert(law, { numRuns, seed, path: process.env.FC_PATH })
  })
}

const values = fc.array(fc.integer({ min: -6, max: 6 }), { maxLength: 24 })
const count = fc.integer({ min: 0, max: 8 })
const size = fc.integer({ min: 1, max: 6 })
const sum = (a: number, x: number) => a + x
const clock = () => new TestScheduler(eq)

// Synchronous, normally completing fixtures only.
function collect<T>(input: rx.Observable<T>) {
  const out: T[] = []
  let completed = false
  const errors: unknown[] = []
  input.subscribe({
    next: x => out.push(x), error: e => errors.push(e), complete: () => { completed = true }
  })
  eq(errors, [])
  eq(completed, true)
  return out
}

function compare<T, R>(xs: T[], op: Op<T, R>, native: Op<T, R>, expected: R[]) {
  const described = rx.from(xs).pipe(op)
  eq(collect(described), expected)
  eq(collect(described), expected) // fresh execution with no shared state
  eq(collect(rx.from(xs).pipe(native)), expected)
}

function contracts({
  takeD, skipD, mapD, distinctD, aggregateD, bufferD, windowD,
  flattenD, gateD, retryD, repeatD, shareD
}: typeof proposal) {
  check('F08 + F09 · two cuts, two reconstructions', fc.property(values, count, (xs, n) => {
    const j = Math.max(0, xs.length - n)
    compare(xs, takeD('count', n), rx.take(n), xs.slice(0, n))
    compare(xs, skipD('count', n), rx.skip(n), xs.slice(n))
    compare(xs, takeD('last', n), rx.takeLast(n), xs.slice(j))
    compare(xs, skipD('last', n), rx.skipLast(n), xs.slice(0, j))
  }))

  check('F08 + F09 · stop testing at the first failure', fc.property(values, (xs) => {
    const ok = (x: number, i: number) => x >= 0 && i < 4
    const first = xs.findIndex((x, i) => !ok(x, i))
    const cut = first < 0 ? xs.length : first
    compare(xs, takeD('while', ok), rx.takeWhile(ok), xs.slice(0, cut))
    compare(xs, takeD('while', ok, true), rx.takeWhile(ok, true), xs.slice(0, cut + 1))
    compare(xs, skipD('while', ok), rx.skipWhile(ok), xs.slice(cut))
    const seen: number[] = []
    collect(rx.from(xs).pipe(skipD('while', (x, i) => { seen.push(x); return ok(x, i) })))
    eq(seen, xs.slice(0, cut + 1))
  }))

  check('F06 · preserve positions and constant identity', fc.property(values, xs => {
    const label = (n: number, i: number) => String(i) + '/' + n
    const fn = () => 7
    compare(xs, mapD('project', label), rx.map(label), xs.map(label))
    compare(xs, mapD('constant', fn), rx.mapTo(fn), xs.map(() => fn))
  }))

  check('F10 · key history versus last emitted value', fc.property(values, xs => {
    const key = (v: number) => Math.abs(v)
    const same = (a: number, b: number) => Math.abs(a - b) < 2
    const kept: number[] = []
    for (const x of xs) if (!kept.length || !same(kept[kept.length - 1], x)) kept.push(x)
    compare(xs, distinctD('all', key), rx.distinct(key),
      xs.filter((x, i) => xs.findIndex(y => key(x) === key(y)) === i))
    compare(xs, distinctD('consecutive', same), rx.distinctUntilChanged(same), kept)
  }))

  check('F12 · prefix states and the completed answer', fc.property(values, xs => {
    const totals = xs.map((_, i) => xs.slice(0, i + 1).reduce(sum, 0))
    compare(xs, aggregateD('scan', sum, 0), rx.scan(sum, 0), totals)
    compare(xs, aggregateD('reduce', sum, 0), rx.reduce(sum, 0), [xs.reduce(sum, 0)])
    compare(xs, aggregateD('array'), rx.toArray(), [xs])
  }))

  check('F14 + F15 · openings, overlap, gaps and empty tails', fc.property(
    values, size, size, (xs, k, d) => {
      // Count arrivals, keeping completion distinct from the final input value.
      const batches: { at: number | 'complete', values: number[] }[] = []
      const chunks: { at: number, values: number[] }[] = []
      for (let i = 0; i <= xs.length; i += d) {
        const group = xs.slice(i, i + k)
        chunks.push({ at: i, values: group })
        if (group.length) batches.push({ at: group.length === k ? i + k : 'complete', values: group })
      }
      compare(xs, bufferD('pairwise'), rx.pairwise(), xs.slice(1).map((v, i) => [xs[i], v]))
      for (const op of [bufferD<number>('count', k, d), rx.bufferCount<number>(k, d)]) {
        let received = 0, complete = false
        const out = rx.from(xs).pipe(
          rx.tap({ next: () => received++, complete: () => { complete = true } }),
          op,
          rx.map(values => ({ at: complete ? 'complete' : received, values }))
        )
        eq(collect(out), batches)
      }
      for (const op of [windowD<number>('count', k, d), rx.windowCount<number>(k, d)]) {
        let received = 0
        const out = rx.from(xs).pipe(
          rx.tap(() => received++), op,
          rx.mergeMap(w => {
            const at = received
            return w.pipe(rx.toArray(), rx.map(values => ({ at, values })))
          })
        )
        eq(collect(out), chunks)
      }
    }
  ))

  // B arrives while A is busy. Distinct frame offsets keep all competing events apart.
  check('F17 · two overlapping requests, four admission policies', fc.property(
    fc.integer({ min: 2, max: 12 }), fc.integer({ min: 1, max: 8 }),
    fc.integer({ min: 1, max: 8 }), (t, u, v) => {
      const aDue = t + 4 * u, bDelay = 4 * v + 2
      for (const mode of ['merge', 'concat', 'switch', 'exhaust'] as const) {
        const aEnd = mode === 'switch' ? t : aDue + 1
        const bStart = mode === 'concat' ? aEnd : t
        const bDue = bStart + bDelay
        const expected: [number, string][] = []
        if (mode !== 'switch') expected.push([aDue, 'A'])
        if (mode !== 'exhaust') expected.push([bDue, 'B'])
        expected.sort(([p], [q]) => p - q)
        expected.push([Math.max(aEnd, mode === 'exhaust' ? 0 : bDue + 1), 'complete'])
        for (const useWrapper of [true, false]) {
          const clock = new TestScheduler(eq)
          clock.run(({ cold, flush, expectSubscriptions }) => {
            const d = (n: number) => '-'.repeat(n)
            const source = cold<string>('A' + d(t - 1) + 'B|')
            const a = cold<string>(d(aDue) + 'A|'), b = cold<string>(d(bDelay) + 'B|')
            const project = (id: string) => id === 'A' ? a : b
            const native = {
              merge: rx.mergeMap(project), concat: rx.concatMap(project),
              switch: rx.switchMap(project), exhaust: rx.exhaustMap(project)
            }
            const op = !useWrapper ? native[mode]
              : mode === 'merge' ? flattenD('merge', project) : flattenD(mode, project)
            const actual: [number, string][] = []
            source.pipe(op).subscribe({
              next: x => actual.push([clock.frame, x]),
              complete: () => actual.push([clock.frame, 'complete']),
              error: () => actual.push([clock.frame, 'error'])
            })
            expectSubscriptions(source.subscriptions).toBe('^' + d(t) + '!')
            expectSubscriptions(a.subscriptions).toBe('^' + d(aEnd - 1) + '!')
            expectSubscriptions(b.subscriptions).toBe(mode === 'exhaust' ? []
              : d(bStart) + '^' + d(bDelay) + '!')
            flush()
            eq(actual, expected, mode)
          })
        }
      }
    }
  ))

  check('F23 + F24 · count starts, teardown and repeated prefixes', fc.property(count, n => {
    const cases = [
      [true, retryD<number>('count', n)], [true, rx.retry<number>(n)],
      [true, retryD<number>('config', { count: n })], [true, rx.retry<number>({ count: n })],
      [false, repeatD<number>('count', n)], [false, rx.repeat<number>(n)],
      [false, repeatD<number>('config', { count: n })], [false, rx.repeat<number>({ count: n })]
    ] as const
    for (const [retrying, run] of cases) {
      let starts = 0, closed = 0
      const seen: (string | number)[] = []
      const source = new rx.Observable<number>(s => {
        s.next(++starts)
        if (retrying) s.error('failure')
        else s.complete()
        return () => { closed++ }
      })
      source.pipe(run).subscribe({
        next: x => seen.push(x), error: e => seen.push(e), complete: () => seen.push('done')
      })
      const total = retrying ? n + 1 : n
      eq([starts, closed], [total, total])
      eq(seen, [...Array.from({ length: total }, (_, i) => i + 1), retrying ? 'failure' : 'done'])
    }
  }))

  // Both values arrive and the source ends before even the first clock tick.
  check('F25 · pending work at completion, error or cancellation', fc.property(
    fc.integer({ min: 2, max: 7 }), size, fc.constantFrom('complete', 'error', 'cancel'),
    (b, gap, end) => {
      const deadline = b + gap + 1
      const at = (n: number) => '-'.repeat(n)
      const final = end === 'complete' ? '|' : end === 'error' ? '#' : ''
      for (const mode of ['sample', 'throttle', 'audit', 'debounce'] as const) {
        const leading = mode === 'throttle'
        const pending = end === 'complete' && (mode === 'audit' || mode === 'debounce')
        const expected = pending
          ? at(mode === 'audit' ? deadline + 1 : b + 1) + '(b|)'
          : (leading ? '-a' + at(b - 1) : at(b + 1)) + final
        for (const useWrapper of [true, false]) {
          const scheduler = clock()
          scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
            const input = cold<string>('-a' + at(b - 2) + 'b' + final)
            const native = { sample: rx.sampleTime, throttle: rx.throttleTime,
                             audit: rx.auditTime, debounce: rx.debounceTime }
            const op = useWrapper ? gateD<string>(mode, 'time', deadline, scheduler)
                                  : native[mode]<string>(deadline, scheduler)
            const stop = '^' + at(b) + '!'
            expectObservable(input.pipe(op), end === 'cancel' ? stop : undefined).toBe(expected)
            expectSubscriptions(input.subscriptions).toBe(stop)
          })
        }
      }
    }
  ))

  check('F30 · two readers, last departure and a fresh connection', fc.property(
    values, values, size, (before, after, k) => {
      const config = { bufferSize: k, refCount: true }
      const cases = [
        [false, shareD<number>('live')], [false, rx.share<number>()],
        [true, shareD<number>('replay', config)], [true, rx.shareReplay<number>(config)]
      ] as const
      for (const [replay, op] of cases) {
        let opens = 0, closes = 0
        const input = new rx.Subject<number>()
        const shared = rx.defer(() => {
          opens++
          return input.pipe(rx.finalize(() => closes++))
        }).pipe(op)
        const a: number[] = [], b: number[] = [], c: number[] = []
        eq(opens, 0)
        const first = shared.subscribe(x => a.push(x))
        before.forEach(x => input.next(x))
        const late = shared.subscribe(x => b.push(x))
        first.unsubscribe()
        eq([opens, closes], [1, 0])
        after.forEach(x => input.next(x))
        late.unsubscribe()
        eq([opens, closes], [1, 1])
        const fresh = shared.subscribe(x => c.push(x))
        input.next(42)
        fresh.unsubscribe()
        eq([opens, closes], [2, 2])
        eq([a, b, c], [before, [...(replay ? before.slice(-k) : []), ...after], [42]])
      }
    }
  ))

  check('Control · same signal, six different jobs', fc.property(values, count, (xs, n) => {
    const i = Math.min(n, xs.length)
    const left = xs.slice(0, i), right = xs.slice(i)
    const input = new rx.Subject<number>(), mark = new rx.Subject<boolean>()
    const finished: string[] = []
    const read = <T>(name: string, s: rx.Observable<T>) => {
      const a: T[] = []
      s.subscribe({ next: x => a.push(x), complete: () => finished.push(name) })
      return a
    }
    const take = read('take', input.pipe(takeD('until', mark)))
    const skip = read('skip', input.pipe(skipD('until', mark)))
    const batches = read('batches', input.pipe(bufferD('signal', mark)))
    const chunks = read('chunks', input.pipe(windowD('signal', mark), rx.mergeMap(w => w.pipe(rx.toArray()))))
    const unique = read('unique', input.pipe(distinctD('all', (x: number) => x, mark)))
    const sampled = read('sampled', input.pipe(gateD('sample', 'signal', mark)))
    left.forEach(x => input.next(x))
    mark.next(false)
    mark.next(false)
    mark.complete()
    eq(finished, ['take'])
    right.forEach(x => input.next(x))
    input.complete()
    eq(finished.sort(), ['batches', 'chunks', 'sampled', 'skip', 'take', 'unique'])
    eq(take, left)
    eq(skip, right)
    eq(batches, [left, [], right])
    eq(chunks, [left, [], right])
    eq(unique, [...new Set(left), ...new Set(right)])
    eq(sampled, left.slice(-1))
  }))

  // Fixed examples isolate activation, termination, cancellation and ownership.
  test('Empty prefixes and synchronous control', () => {
    // Smallest failure found by forcing an inclusive boundary in a disposable copy.
    const valid = (x: number) => x >= 0
    eq(collect(rx.of(-1).pipe(takeD('while', valid))), [])
    eq(collect(rx.of(-1).pipe(takeD('while', valid, true))), [-1])
    eq(collect(rx.of(-1).pipe(skipD('while', valid))), [-1])

    let starts = 0
    const source = rx.defer(() => { starts++; return rx.of(1) })
    eq(collect(source.pipe(takeD('count', 0))), [])
    eq(collect(source.pipe(takeD('until', rx.of(false)))), [])
    eq(starts, 0)
    eq(collect(source.pipe(skipD('until', rx.of(false)))), [1])
    eq(starts, 1)
    eq(collect(source.pipe(takeD('until', rx.EMPTY))), [1])
    eq(collect(source.pipe(skipD('until', rx.EMPTY))), [])
  })

  test('Three counts matches or arrivals', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const data = cold('100ms a 99ms b 99ms c 99ms d 99ms e 99ms f 99ms g 99ms h|',
      { a: 1, b: 2, c: 3, d: 4, e: 5, f: 6, g: 7, h: 8 })
    const even = (x: number) => x % 2 === 0
    expectObservable(data.pipe(rx.filter(even), takeD('count', 3)))
      .toBe('200ms b 199ms d 199ms (f|)', { b: 2, d: 4, f: 6 })
    expectObservable(data.pipe(takeD('count', 3), rx.filter(even)))
      .toBe('200ms b 99ms |', { b: 2 })
    expectSubscriptions(data.subscriptions).toBe(['^ 599ms !', '^ 299ms !'])
  }))

  test('Stop before or after the fold', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const data = cold('10ms a 9ms b 9ms c 9ms |', { a: 2, b: 3, c: 7 })
    const stop = cold('25ms s', { s: false })
    expectObservable(data.pipe(takeD('until', stop), aggregateD('reduce', sum, 0)))
      .toBe('25ms (x|)', { x: 5 })
    expectObservable(data.pipe(aggregateD('reduce', sum, 0), takeD('until', stop)))
      .toBe('25ms |')
    expectSubscriptions(data.subscriptions).toBe(['^ 24ms !', '^ 24ms !'])
    expectSubscriptions(stop.subscriptions).toBe(['^ 24ms !', '^ 24ms !'])
  }))

  test('Error and unsubscribe discard pending Batches and totals', () => clock().run(({ cold, expectObservable }) => {
    const data = cold('-a-b-c-#', { a: 1, b: 2, c: 3 })
    const groups = data.pipe(bufferD('count', 2))
    expectObservable(groups).toBe('---g---#', { g: [1, 2] })
    expectObservable(groups, '^-----!').toBe('---g', { g: [1, 2] })
    const total = data.pipe(aggregateD('reduce', sum, 0))
    expectObservable(total).toBe('-------#')
    expectObservable(total, '^-----!').toBe('')
  }))

  test('Stop closes active work and drops the waiting request', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const ids = cold<string>('ab-----|'), a = cold('----A|'), b = cold('-B|')
    const pending = ids.pipe(flattenD('concat', id => id === 'a' ? a : b))
    expectObservable(pending, '^--!').toBe('')
    expectSubscriptions(ids.subscriptions).toBe('^--!')
    expectSubscriptions(a.subscriptions).toBe('^--!')
    expectSubscriptions(b.subscriptions).toBe([])
  }))

  test('Cancellation while waiting prevents both kinds of restart', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const bad = cold('-#'), good = cold('-|')
    expectObservable(bad.pipe(retryD('config', { count: 2, delay: 5 })), '^--!').toBe('')
    expectObservable(good.pipe(repeatD('config', { count: 2, delay: 5 })), '^--!').toBe('')
    expectSubscriptions(bad.subscriptions).toBe('^!')
    expectSubscriptions(good.subscriptions).toBe('^!')
  }))

  test('Replay retains successful completion and resets after failure', () => {
    let starts = 0
    const source = rx.defer(() => ++starts === 1 ? rx.throwError(() => 'failed') : rx.of(2, 3))
    const shared = source.pipe(shareD('replay', { bufferSize: 1, refCount: true }))
    const errors: unknown[] = []
    shared.subscribe({ error: e => errors.push(e) })
    eq(errors, ['failed'])
    eq(collect(shared), [2, 3])
    eq(collect(shared), [3])
    eq(starts, 2)
  })

  test('Exceptions propagate and release the subscription', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input = cold('-a-b-c-|')
    const bad = input.pipe(mapD('project', x => {
      if (x === 'b') throw 'bad item'
      return x
    }))
    expectObservable(bad).toBe('-a-#', undefined, 'bad item')
    expectSubscriptions(input.subscriptions).toBe('^--!')
  }))

  test('Set and adjacent equality can disagree', () => {
    const data = rx.of(NaN, NaN)
    eq(collect(data.pipe(distinctD('all'))), [NaN])
    eq(collect(data.pipe(distinctD('consecutive'))), [NaN, NaN])
  })

  // -- Workflow example. Inputs are decoded directions or ticks.
  type Direction = 'up' | 'right' | 'down' | 'left'
  type Action = Direction | 'tick'
  type Frame = { heading: Direction, pending: Direction | null, move: Direction | null }
  const opposite = { up: 'down', down: 'up', left: 'right', right: 'left' } as const
  function update(s: Frame, action: Action): Frame {
    if (action === 'tick') {
      const heading = s.pending ?? s.heading
      return { heading, pending: null, move: heading }
    }
    const legal = action !== s.heading && action !== opposite[s.heading]
    return { ...s, pending: s.pending ?? (legal ? action : null), move: null }
  }
  function controller(actions: rx.Observable<Action>, stop: rx.Observable<unknown>) {
    const initial: Frame = { heading: 'right', pending: null, move: null }
    const state = actions.pipe(
      aggregateD('scan', update, initial), rx.startWith(initial),
      takeD('until', stop), shareD('replay', { bufferSize: 1, refCount: true })
    )
    const headings = state.pipe(mapD('project', s => s.heading), distinctD('consecutive'))
    const moves = state.pipe(skipD('count', 1), mapD('project', s => s.move),
      rx.filter((x): x is Direction => x !== null))
    return { headings, moves }
  }

  // The oracle groups keys by tick, using a separate allowed-turn table.
  function oracle(history: Action[]) {
    const allowed: Record<Direction, Direction[]> = {
      right: ['up', 'down'], left: ['up', 'down'],
      up: ['left', 'right'], down: ['left', 'right']
    }
    let heading: Direction = 'right', begin = 0
    const headings: Direction[] = [heading], moves: Direction[] = []
    history.forEach((x, i) => {
      if (x !== 'tick') return
      const next = history.slice(begin, i).find((d): d is Direction =>
        d !== 'tick' && allowed[heading].includes(d))
      if (next) {
        heading = next
        headings.push(heading)
      }
      moves.push(heading)
      begin = i + 1
    })
    return { headings, moves }
  }

  check('Workflow · live moves and current heading at every join', fc.property(
    fc.array(fc.constantFrom<Action>('up', 'down', 'left', 'right', 'tick'), { maxLength: 30 }),
    fc.nat({ max: 30 }), (history, join) => {
      let starts = 0, closes = 0, done = 0
      const actions = new rx.Subject<Action>(), stop = new rx.Subject<void>()
      const outputs = controller(rx.defer(() => {
        starts++
        return actions.pipe(rx.finalize(() => closes++))
      }), stop)
      function observe(which: keyof typeof outputs) {
        const seen: Direction[] = []
        outputs[which].subscribe({ next: v => seen.push(v), complete: () => done++ })
        return seen
      }
      const headings = observe('headings'), moves = observe('moves')
      const prefix = history.slice(0, join)
      prefix.forEach(x => actions.next(x))
      const lateHeadings = observe('headings'), lateMoves = observe('moves')
      const before = oracle(prefix)
      eq(lateHeadings, before.headings.slice(-1))
      eq(lateMoves, [])
      history.slice(join).forEach(x => actions.next(x))
      stop.next()
      actions.next('tick')
      const expected = oracle(history)
      eq({ headings, moves }, expected)
      eq(lateHeadings, expected.headings.slice(before.headings.length - 1))
      eq(lateMoves, expected.moves.slice(before.moves.length))
      eq([starts, closes, done], [1, 1, 4])
    }
  ))

  test('First legal turn wins and replay is not a move', () => {
    const actions = new rx.Subject<Action>(), stop = new rx.Subject<void>()
    const { headings, moves } = controller(actions, stop)
    const h: Direction[] = [], m: Direction[] = [], late: Direction[] = []
    headings.subscribe(x => h.push(x))
    moves.subscribe(x => m.push(x))
    actions.next('up')
    actions.next('left')
    actions.next('tick')
    moves.subscribe(x => late.push(x))
    actions.next('tick')
    stop.next()
    eq([h, m, late], [['right', 'up'], ['up', 'up'], ['up']])
  })

  test('A third request waits for one of two places', () => clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const ids = cold<string>('abc|')
    const a = cold('------x|'), b = cold('--y|'), c = cold('-z|')
    const project = (id: string) => id === 'a' ? a : id === 'b' ? b : c
    expectObservable(ids.pipe(flattenD('merge', project, 2))).toBe('---y-zx|')
    expectSubscriptions(a.subscriptions).toBe('^------!')
    expectSubscriptions(b.subscriptions).toBe('-^--!')
    expectSubscriptions(c.subscriptions).toBe('----^-!')
  }))
}

describe('RD-06 against RD-05 exports', () => contracts(rd05))
describe('RD-06 against the experimental subset', () => contracts(proposal))
