import { test } from 'node:test'
import assert from 'node:assert/strict'
import { Observable, of, EMPTY, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { takeD, skipD } from '../dist/take-skip/index.js'
const run = fn => new TestScheduler(assert.deepEqual).run(fn)
const values = {a:1,b:2,c:3,d:4,e:5}
const input = '-a-b-c-d-e-|'
for (const [label,policy,expected,sub] of [
 ['take count',takeD('count',2),'-a-(b|)','^--!'],
 ['take last',takeD('last',2),'-----------(de|)','^----------!'],
 ['take while',takeD('while',v=>v<3),'-a-b-|','^----!'],
 ['take while inclusive',takeD('while',v=>v<3,true),'-a-b-(c|)','^----!'],
 ['skip count',skipD('count',2),'-----c-d-e-|','^----------!'],
 ['skip last',skipD('last',2),'-----a-b-c-|','^----------!'],
 ['skip while',skipD('while',v=>v<3),'-----c-d-e-|','^----------!']
]) test(label,()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const source=cold(input,values)
 expectObservable(source.pipe(policy)).toBe(expected,values)
 expectSubscriptions(source.subscriptions).toBe(sub)
}))
test('take until false notification closes both connections',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const source=cold(input,values), signal=cold('------x--|',{x:false})
 expectObservable(source.pipe(takeD('until',signal))).toBe('-a-b-c|',values)
 expectSubscriptions(source.subscriptions).toBe('^-----!')
 expectSubscriptions(signal.subscriptions).toBe('^-----!')
}))
test('skip until false notification opens gate and disconnects notifier immediately',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const source=cold(input,values), signal=cold('------x--|',{x:false})
 expectObservable(source.pipe(skipD('until',signal))).toBe('-------d-e-|',values)
 expectSubscriptions(source.subscriptions).toBe('^----------!')
 expectSubscriptions(signal.subscriptions).toBe('^-----!')
}))
test('empty notifier completion opens or closes neither gate',()=>run(({cold,expectObservable})=>{
 const source=cold(input,values), signal=cold('---|')
 expectObservable(source.pipe(takeD('until',signal))).toBe(input,values)
 expectObservable(source.pipe(skipD('until',signal))).toBe('-----------|')
}))
test('takeD until synchronous notifier never connects source; skipD allows it',()=>{
 let starts=0
 const source=new Observable(s=>{starts++;s.next(1);s.complete()})
 source.pipe(takeD('until',of(false))).subscribe()
 assert.equal(starts,0)
 const out=[]
 source.pipe(skipD('until',of(false))).subscribe(v=>out.push(v))
 assert.deepEqual(out,[1]); assert.equal(starts,1)
})
test('skip while latches on the first false and does not reevaluate',()=>{
 const seen=[],out=[]
 of(1,3,1).pipe(skipD('while',v=>{seen.push(v);return v<3})).subscribe(v=>out.push(v))
 assert.deepEqual(seen,[1,3]);assert.deepEqual(out,[3,1])
})
test('time control uses a timer source',()=>run(({cold,expectObservable})=>{
 const source=cold(input,values)
 expectObservable(source.pipe(takeD('until',timer(6)))).toBe('-a-b-c|',values)
 expectObservable(source.pipe(skipD('until',timer(6)))).toBe('-------d-e-|',values)
}))
