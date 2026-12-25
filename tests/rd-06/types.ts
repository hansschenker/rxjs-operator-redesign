// Compiling this file verifies inferred outputs and invalid calls. Never executed.
import * as rx from 'rxjs'
import * as rd05 from '../../dist/index.js'
import {
  takeD, skipD, mapD, distinctD, aggregateD, bufferD, windowD,
  flattenD, gateD, retryD, repeatD, shareD
} from './proposal.js'

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends
  (<T>() => T extends B ? 1 : 2) ? true : false
type Expect<T extends true> = T
function verifyTypes(numbers: rx.Observable<number>, mixed: rx.Observable<number | string>) {
  const isText = (x: number | string): x is string => typeof x === 'string'
  const a = mixed.pipe(takeD('while', isText))
  const b = mixed.pipe(takeD('while', isText, true))
  const c = mixed.pipe(skipD('while', isText))
  const d = numbers.pipe(mapD('project', n => n.toFixed()))
  const e = numbers.pipe(mapD('constant', () => 1))
  const f = numbers.pipe(distinctD('all', n => n.toFixed()))
  const g = numbers.pipe(aggregateD('scan', (s, n) => s + n.toFixed(), ''))
  const h = numbers.pipe(aggregateD('array'))
  const i = numbers.pipe(bufferD('pairwise'))
  const j = numbers.pipe(bufferD('count', 2))
  const k = numbers.pipe(windowD('signal', rx.EMPTY))
  const l = numbers.pipe(flattenD('merge', n => rx.of(n.toFixed()), 2))
  const m = numbers.pipe(gateD('sample', 'signal', rx.NEVER))
  const n = numbers.pipe(retryD('config', { count: 1, delay: 10 }))
  const o = numbers.pipe(repeatD('count', 2))
  const p = numbers.pipe(shareD('replay', { bufferSize: 1, refCount: true }))
  type Results = [
    Expect<Equal<typeof a, rx.Observable<string>>>,
    Expect<Equal<typeof b, rx.Observable<number | string>>>,
    Expect<Equal<typeof c, rx.Observable<number | string>>>,
    Expect<Equal<typeof d, rx.Observable<string>>>,
    Expect<Equal<typeof e, rx.Observable<() => number>>>,
    Expect<Equal<typeof f, rx.Observable<number>>>,
    Expect<Equal<typeof g, rx.Observable<string>>>,
    Expect<Equal<typeof h, rx.Observable<number[]>>>,
    Expect<Equal<typeof i, rx.Observable<[number, number]>>>,
    Expect<Equal<typeof j, rx.Observable<number[]>>>,
    Expect<Equal<typeof k, rx.Observable<rx.Observable<number>>>>,
    Expect<Equal<typeof l, rx.Observable<string>>>,
    Expect<Equal<typeof m, typeof numbers>>,
    Expect<Equal<typeof n, typeof numbers>>,
    Expect<Equal<typeof o, typeof numbers>>,
    Expect<Equal<typeof p, typeof numbers>>
  ]
  // @ts-expect-error Count requires a number.
  takeD('count', isText)
  // @ts-expect-error The first failure can be a number.
  const textOnly: rx.Observable<string> = b
  // @ts-expect-error Skip has no inclusive option.
  skipD('while', isText, true)
  // @ts-expect-error A projection must be callable.
  mapD('project', 3)
  // @ts-expect-error Equality must return a boolean.
  distinctD('consecutive', () => 7)
  // @ts-expect-error The lab requires a seed.
  aggregateD('scan', (s: number, v: number) => s + v)
  // @ts-expect-error A signal cannot supply the stride.
  bufferD('count', 2, rx.NEVER)
  // @ts-expect-error Chunks have no pairwise policy.
  windowD('pairwise')
  // @ts-expect-error Latest-only cannot take a concurrency limit.
  flattenD('switch', (n: number) => rx.of(n), 2)
  // @ts-expect-error A sample tick source is not a debounce duration.
  gateD('debounce', 'signal', rx.NEVER)
  // @ts-expect-error This retry policy fixes the total retry budget.
  retryD('config', { count: 3, resetOnSuccess: true })
  // @ts-expect-error Explicit pass count required.
  repeatD('config', { delay: 1 })
  // @ts-expect-error Explicit ownership required.
  shareD('replay', { bufferSize: 1 })
}

// Two differences between a small wrapper and the wider APIs deserve separate checks.
function verifyBoundaries(numbers: rx.Observable<0 | 1>) {
  const native = numbers.pipe(rx.takeWhile(Boolean))
  const existing = numbers.pipe(rd05.takeD('while', Boolean))
  const wrapper = numbers.pipe(takeD('while', Boolean))
  const explicit = numbers.pipe(takeD<0 | 1>('while', Boolean))
  const isOne = (x: 0 | 1): x is 1 => x === 1
  const guarded = numbers.pipe(takeD('while', isOne))
  type Native = Expect<Equal<typeof native, rx.Observable<1>>>
  type Existing = Expect<Equal<typeof existing, rx.Observable<unknown>>>
  type Inferred = Expect<Equal<typeof wrapper, rx.Observable<unknown>>>
  type Explicit = Expect<Equal<typeof explicit, rx.Observable<0 | 1>>>
  type Guarded = Expect<Equal<typeof guarded, rx.Observable<1>>>
  // @ts-expect-error Legacy reference counting requires a connectable source.
  numbers.pipe(shareD('refCount'))
}
