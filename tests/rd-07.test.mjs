import assert from 'node:assert/strict'
import { test } from 'node:test'
import { defer, finalize, map, of, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { bufferD, flattenD, takeD } from '../dist/index.js'

const readings = '-1-2-3-4-5-6-7-8-9-|'
const values = { 1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6, 7: 7, 8: 8, 9: 9 }

test('RD-07 · Take ends on a control value, even false, but ignores silent completion', () => {
  new TestScheduler(assert.deepEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold(readings, values)
    const stop$ = cold('----------------s|', { s: false })
    expectObservable(source.pipe(takeD('until', stop$))).toBe('-1-2-3-4-5-6-7-8|', values)
    expectSubscriptions(source.subscriptions).toBe('^---------------!')
    expectSubscriptions(stop$.subscriptions).toBe('^---------------!')

    const silent$ = cold('--|')
    expectObservable(cold(readings, values).pipe(takeD('until', silent$))).toBe(readings, values)
  })
})

test('RD-07 · Batch size and stride determine overlap, completion releases partial Batches', () => {
  const batches = []
  of(1, 2, 3, 4, 5, 6, 7, 8).pipe(bufferD('count', 5, 2))
    .subscribe(batch => batches.push(batch))
  assert.deepEqual(batches, [[1, 2, 3, 4, 5], [3, 4, 5, 6, 7], [5, 6, 7, 8], [7, 8]])
})

// Each cold Branch acknowledges its Batch by the first reading, ten frames after admission.
function observeWorkflow(stopAtInput) {
  const clock = new TestScheduler(assert.deepEqual)
  const starts = [], ends = [], replies = []
  clock.run(({ cold }) => {
    const readings$ = cold(readings, values)
    const stop$ = cold('----------------s|', { s: false })
    const project = batch => defer(() => {
      const id = batch[0]
      starts.push([id, clock.frame])
      return timer(10).pipe(
        map(() => id),
        finalize(() => ends.push([id, clock.frame]))
      )
    })
    const result$ = stopAtInput
      ? readings$.pipe(takeD('until', stop$), bufferD('count', 5, 2), flattenD('merge', project, 3))
      : readings$.pipe(bufferD('count', 5, 2), flattenD('merge', project, 3), takeD('until', stop$))
    result$.subscribe({
      next: id => replies.push([id, clock.frame]),
      error: assert.fail,
      complete: () => replies.push(['complete', clock.frame])
    })
  })
  return { starts, ends, replies }
}

test('RD-07 · Stop input, then drain the Batches with at most three active Branches', () => {
  const { starts, ends, replies } = observeWorkflow(true)
  // Two Batches become ready at frame 16. The fourth waits for the first slot at 19.
  assert.deepEqual(starts, [[1, 9], [3, 13], [5, 16], [7, 19]])
  assert.deepEqual(ends, [[1, 19], [3, 23], [5, 26], [7, 29]])
  assert.deepEqual(replies, [...ends, ['complete', 29]])
})

test('RD-07 · Stop output, cancel active Branches and discard open Batches', () => {
  const { starts, ends, replies } = observeWorkflow(false)
  assert.deepEqual(starts, [[1, 9], [3, 13]])
  assert.deepEqual(ends, [[1, 16], [3, 16]])
  assert.deepEqual(replies, [['complete', 16]])
})
