import { describe, test } from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, NEVER, Observable, Subject, config, concat, of, take, throwError } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { defaultIf, defaultIfError } from '../dist/fallback/index.js'

const trace = source => {
  const events = []
  source.subscribe({ next: value => events.push(['N', value]), error: error => events.push(['E', error]), complete: () => events.push(['C']) })
  return events
}
const failure = new Error('Timeout')
const run = scenario => new TestScheduler(assert.deepEqual).run(scenario)

describe('Fallback family', () => {
  test('empty completion emits one fallback then completes at the same instant', () => {
    run(({cold, expectObservable, expectSubscriptions}) => {
      const source = cold('---|')
      expectObservable(source.pipe(defaultIf('empty', 0))).toBe('---(a|)', {a:0})
      expectSubscriptions(source.subscriptions).toBe('^--!')
    })
  })
  test('nonempty completion retains zero, false, empty string and null as actual emissions', () => {
    assert.deepEqual(trace(of(0,false,'',null).pipe(defaultIf('empty', 9))), [['N',0],['N',false],['N',''],['N',null],['C']])
  })
  test('error fallback and completion occur at error time after earlier values', () => {
    run(({cold, expectObservable, expectSubscriptions}) => {
      const source = cold('-a--#', {a:1}, failure)
      expectObservable(source.pipe(defaultIf('error', 9))).toBe('-a--(b|)', {a:1,b:9})
      expectSubscriptions(source.subscriptions).toBe('^---!')
    })
  })
  test('unselected error propagates and empty policy does not catch it', () => {
    assert.deepEqual(trace(throwError(() => failure).pipe(defaultIf('empty', 0))), [['E',failure]])
  })
  test('defaultIfError is a convenience for the error policy', () => {
    assert.deepEqual(trace(throwError(() => failure).pipe(defaultIfError([]))), [['N',[]],['C']])
    assert.deepEqual(trace(EMPTY.pipe(defaultIfError(0))), [['C']])
  })
  test('nullish policy replaces only null and undefined', () => {
    assert.deepEqual(trace(of(null,undefined,0,false,'').pipe(defaultIf('nullish', 9))), [['N',9],['N',9],['N',0],['N',false],['N',''],['C']])
  })
  test('predicate policies combine with OR and resolve at most once per occurrence', () => {
    let calls=0, later=0
    const out = of(null,-2,4).pipe(defaultIf(['nullish', v => v < 0, v => {later++; return v === -2}], () => ++calls))
    assert.deepEqual(trace(out), [['N',1],['N',2],['N',4],['C']])
    assert.equal(calls,2)
    assert.equal(later,1)
  })
  test('replacement counts as an occurrence and does not produce extra empty fallback', () => {
    assert.deepEqual(trace(of(null).pipe(defaultIf(['nullish','empty'], 'fallback'))), [['N','fallback'],['C']])
  })
  test('error factory receives original error, runs only on match and once per subscription', () => {
    let calls=0
    const op = defaultIf('error', err => { assert.equal(err,failure); return ++calls })
    assert.deepEqual(trace(of(8).pipe(op)), [['N',8],['C']])
    assert.equal(calls,0)
    const workflow = throwError(() => failure).pipe(op)
    assert.equal(calls,0)
    assert.deepEqual(trace(workflow), [['N',1],['C']])
    assert.deepEqual(trace(workflow), [['N',2],['C']])
  })
  test('factory and predicate exceptions become downstream errors even with error policy', () => {
    const bug = new Error('callback failed')
    for (const source of [
      of(-1).pipe(defaultIf(['error', () => {throw bug}], 0)),
      EMPTY.pipe(defaultIf(['empty','error'], () => {throw bug})),
      throwError(() => failure).pipe(defaultIf('error', () => {throw bug})),
      of(null).pipe(defaultIf(['nullish','error'], () => {throw bug}))
    ]) assert.deepEqual(trace(source), [['E',bug]])
  })
  test('a factory may emit a function value without invoking that value', () => {
    const fn = () => 5
    assert.deepEqual(trace(EMPTY.pipe(defaultIf('empty', () => fn))), [['N',fn],['C']])
  })
  test('subscription state is independent even with overlapping viewers and a live source', () => {
    const input = new Subject()
    const output = input.pipe(defaultIf('empty', 0))
    const a=[], b=[]
    output.subscribe(v=>a.push(v))
    input.next(5)
    output.subscribe(v=>b.push(v))
    input.complete()
    assert.deepEqual(a,[5]); assert.deepEqual(b,[0])
  })
  test('silent source does not default before termination or upon unsubscription', () => {
    let calls=0
    run(({expectObservable}) => {
      expectObservable(NEVER.pipe(defaultIf(['empty','error'], () => ++calls)), '^----!').toBe('-----')
    })
    assert.equal(calls,0)
  })
  test('synchronous downstream take(1) cancels upstream immediately', () => {
    let reads=0, releases=0, calls=0
    const source = new Observable(subscriber => {
      for(const value of [null, null, null]) {
        if (subscriber.closed) break
        reads++; subscriber.next(value)
      }
      subscriber.complete()
      return () => releases++
    })
    assert.deepEqual(trace(source.pipe(defaultIf(['nullish','empty'], () => ++calls), take(1))), [['N',1],['C']])
    assert.deepEqual([reads,calls,releases],[1,1,1])
  })
  test('asynchronous cancellation releases source at requested time', () => {
    run(({cold, expectObservable, expectSubscriptions}) => {
      const source = cold('-a--#', {a:1}, failure)
      expectObservable(source.pipe(defaultIf('error', 9)), '^--!').toBe('-a-', {a:1})
      expectSubscriptions(source.subscriptions).toBe('^--!')
    })
  })
  test('the condition list is captured when the operator is created', () => {
    const conditions = ['empty']
    const op = defaultIf(conditions, 0)
    conditions.push('error')
    assert.deepEqual(trace(throwError(() => failure).pipe(op)), [['E',failure]])
  })
  test('observer exceptions and stopped notifications remain GlobalConfig diagnostics', async () => {
    const previousError = config.onUnhandledError
    const previousStopped = config.onStoppedNotification
    const observerFailure = new Error('render failed')
    const unhandled = [], stopped = []
    let fallbacks=0
    try {
      config.onUnhandledError = error => unhandled.push(error)
      config.onStoppedNotification = notification => stopped.push(notification.kind)
      of(1).pipe(defaultIf('error', () => ++fallbacks)).subscribe(() => { throw observerFailure })
      let endpoint
      const source = new Observable(subscriber => { endpoint=subscriber })
      const connection = source.pipe(defaultIf('error', () => ++fallbacks)).subscribe()
      connection.unsubscribe()
      endpoint.error(failure)
      await new Promise(resolve => setTimeout(resolve, 20))
      assert.deepEqual(unhandled,[observerFailure])
      assert.deepEqual(stopped,['E'])
      assert.equal(fallbacks,0)
    } finally {
      config.onUnhandledError=previousError
      config.onStoppedNotification=previousStopped
    }
  })
  test('finite histories obey all 16 policy combinations and both termination types', () => {
    const alphabet = [null, undefined, -1, 0, 2]
    const histories = [[], ...alphabet.map(x=>[x]), ...alphabet.flatMap(x=>alphabet.map(y=>[x,y]))]
    const policies = ['empty','error','nullish',v=>typeof v==='number' && v<0]
    for (let mask=0;mask<16;mask++) for (const values of histories) for (const failed of [false,true]) {
      const selected=policies.filter((_,i)=>mask & (1<<i))
      const source=concat(of(...values),failed?throwError(()=>failure):EMPTY)
      const expected=values.map(v=>['N', ((mask&4)&&v==null)||((mask&8)&&typeof v==='number'&&v<0)?99:v])
      if (failed) { if(mask&2) expected.push(['N',99],['C']); else expected.push(['E',failure]) }
      else { if (!values.length && (mask&1)) expected.push(['N',99]); expected.push(['C']) }
      assert.deepEqual(trace(source.pipe(defaultIf(selected,99))), expected)
    }
  })
})
