import { test } from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import * as r from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const inventory = JSON.parse(readFileSync(new URL('../research/inventory.json',import.meta.url)))
const trace = source => {
 const out=[]
 source.subscribe({next:v=>out.push(['N',v]),error:e=>out.push(['E',e?.message??e]),complete:()=>out.push(['C'])})
 return out
}
const complete = (...values)=>[...values.map(v=>['N',v]),['C']]
const run = fn => new TestScheduler(assert.deepEqual).run(fn)
const witnesses = new Map()
function family(id, description, fn) {
 assert(!witnesses.has(id),id)
 witnesses.set(id,description)
 test(id+' · '+description,fn)
}
test('Complete public inventory, exact aliases, qualified names, pinned version',()=>{
 const output=JSON.parse(execFileSync(process.execPath,['research/inventory.mjs'],{encoding:'utf8'}))
 assert.deepEqual(output,inventory.counts)
 assert.equal(output.classifiedSemanticBindings,144)
 assert.equal(output.distinctPipeableFunctionIdentities,110)
})
family('F01','Adapt values and remove event registration on cancellation',()=>{
 assert.deepEqual(trace(r.from([1,2])),complete(1,2))
 const listeners=new Set()
 const adapter=r.fromEventPattern(fn=>listeners.add(fn),fn=>listeners.delete(fn))
 const out=[], sub=adapter.subscribe(v=>out.push(v))
 assert.equal(listeners.size,1); for(const f of listeners) f(7)
 sub.unsubscribe(); assert.equal(listeners.size,0); assert.deepEqual(out,[7])
})
family('F02','Generate a finite sequence from state',()=>{
 assert.deepEqual(trace(r.range(4,3)),complete(4,5,6))
 assert.deepEqual(trace(r.generate(4,x=>x<7,x=>x+1)),complete(4,5,6))
})
family('F03','Clock emits according to schedule and cancels',()=>run(({expectObservable})=>{
 expectObservable(r.timer(2,3),'---------!').toBe('--a--b--c',{a:0,b:1,c:2})
}))
family('F04','Subscription chooses source and owns its resource',()=>{
 let selected=1, disposed=0
 const source=r.defer(()=>r.of(selected))
 assert.deepEqual(trace(source),complete(1));selected=2
 assert.deepEqual(trace(source),complete(2))
 const sub=r.using(()=>({unsubscribe:()=>disposed++}),()=>r.NEVER).subscribe()
 assert.equal(disposed,0);sub.unsubscribe();assert.equal(disposed,1)
})
family('F05','No data does not determine lifecycle',()=>{
 assert.deepEqual(trace(r.EMPTY),complete())
 assert.deepEqual(trace(r.throwError(()=>new Error('oops'))),[['E','oops']])
 const sub=r.NEVER.subscribe({next:()=>assert.fail(),complete:()=>assert.fail()})
 assert.equal(sub.closed,false);sub.unsubscribe();assert.equal(sub.closed,true)
})
family('F06','Project one value per next and preserve order',()=>{
 assert.deepEqual(trace(r.of(1,2,3).pipe(r.map(x=>x*2))),complete(2,4,6))
 assert.deepEqual(trace(r.of({a:1},{}).pipe(r.pluck('a'))),complete(1,undefined))
})
family('F07','Admission may suppress every next but retains completion',()=>{
 assert.deepEqual(trace(r.of(1,2,3).pipe(r.filter(x=>x%2===1))),complete(1,3))
 assert.deepEqual(trace(r.of(1,2).pipe(r.ignoreElements())),complete())
 const [odd,even]=r.partition(r.of(1,2,3),x=>x%2===1)
 assert.deepEqual(trace(odd),complete(1,3));assert.deepEqual(trace(even),complete(2))
})
family('F08','Prefix retention cancels; suffix waits for completion',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const a=cold('-a-b-c-|'),b=cold('-a-b-c-|')
 expectObservable(a.pipe(r.take(2))).toBe('-a-(b|)')
 expectSubscriptions(a.subscriptions).toBe('^--!')
 expectObservable(b.pipe(r.takeLast(2))).toBe('-------(bc|)')
 expectSubscriptions(b.subscriptions).toBe('^------!')
}))
family('F09','While omission latches after first predicate failure',()=>{
 assert.deepEqual(trace(r.of(1,3,1).pipe(r.skipWhile(x=>x<3))),complete(3,1))
 assert.deepEqual(trace(r.of(1,2,3).pipe(r.skipLast(1))),complete(1,2))
})
family('F10','All-seen versus consecutive comparison memory',()=>{
 const x=r.of(1,1,2,1)
 assert.deepEqual(trace(x.pipe(r.distinct())),complete(1,2))
 assert.deepEqual(trace(x.pipe(r.distinctUntilChanged())),complete(1,2,1))
})
family('F11','Query result and uniqueness assertion differ',()=>{
 const x=r.of(2,4,5)
 assert.deepEqual(trace(x.pipe(r.every(v=>v%2===0))),complete(false))
 assert.deepEqual(trace(x.pipe(r.find(v=>v>2))),complete(4))
 assert.deepEqual(trace(r.EMPTY.pipe(r.isEmpty())),complete(true))
 assert.equal(trace(x.pipe(r.single(v=>v%2===0)))[0][0],'E')
 assert.deepEqual(trace(x.pipe(r.sequenceEqual(r.of(2,4,5)))),complete(true))
})
family('F12','Intermediate and final accumulation; empty collection',()=>{
 const x=r.of(1,2,3)
 assert.deepEqual(trace(x.pipe(r.scan((a,b)=>a+b,0))),complete(1,3,6))
 assert.deepEqual(trace(x.pipe(r.reduce((a,b)=>a+b,0))),complete(6))
 assert.deepEqual(trace(r.EMPTY.pipe(r.toArray())),complete([]))
})
family('F13','Latest asynchronous accumulation cancels old branch',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const a=cold('----x|',{x:1}),b=cold('--y|',{y:2})
 const source=cold('a-b---|',{a,b})
 expectObservable(source.pipe(r.switchScan((_,branch)=>branch,0))).toBe('----y-|',{y:2})
 expectSubscriptions(a.subscriptions).toBe('^-!')
 expectSubscriptions(b.subscriptions).toBe('--^--!')
}))
family('F14','Batch incomplete tail versus full adjacent pair',()=>{
 const x=r.of(1,2,3)
 assert.deepEqual(trace(x.pipe(r.bufferCount(2))),complete([1,2],[3]))
 assert.deepEqual(trace(x.pipe(r.pairwise())),complete([1,2],[2,3]))
})
family('F15','Live chunk delivered before its contents',()=>{
 const events=[]
 r.of(1,2,3).pipe(r.windowCount(2)).subscribe({next:w=>{
   events.push('open'); w.subscribe({next:v=>events.push(v),complete:()=>events.push('close')})
 },complete:()=>events.push('done')})
 assert.deepEqual(events,['open',1,2,'close','open',3,'close','done'])
})
family('F16','Keyed live groups allocate by key',()=>{
 const result=[]
 r.of(1,2,3,4).pipe(r.groupBy(v=>v%2)).subscribe(group=>{
   const a=[group.key];result.push(a);group.subscribe(v=>a.push(v))
 })
 assert.deepEqual(result,[[1,1,3],[0,2,4]])
})
family('F17','Four flattening policies govern branch lifetime',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const scenarios=[
   ['merge',r.mergeAll()],
   ['concat',r.concatAll()],
   ['switch',r.switchAll()],
   ['exhaust',r.exhaustAll()]
 ]
 for(const [name,op] of scenarios){
   const a=cold('---x|',{x:1}), b=cold('---y|',{y:2})
   const outer=cold('a-b-----|',{a,b})
   const expected={merge:'---x-y--|',concat:'---x---y|',switch:'-----y--|',exhaust:'---x----|'}[name]
   expectObservable(outer.pipe(op)).toBe(expected,{x:1,y:2})
   expectSubscriptions(a.subscriptions).toBe(name==='switch'?'^-!':'^---!')
   expectSubscriptions(b.subscriptions).toBe(name==='exhaust'?[]:name==='concat'?'----^---!':'--^---!')
 }
}))
family('F18','Branch outputs become further inputs',()=>{
 assert.deepEqual(trace(r.of(1).pipe(r.expand(x=>x<4?r.of(x+1):r.EMPTY))),complete(1,2,3,4))
})
family('F19','Latest coordination differs from alignment and final join',()=>{
 const a=r.of(1,2),b=r.of('a','b')
 assert.deepEqual(trace(r.combineLatest([a,b])),complete([2,'a'],[2,'b']))
 assert.deepEqual(trace(r.zip(a,b)),complete([1,'a'],[2,'b']))
 assert.deepEqual(trace(r.forkJoin([a,b])),complete([2,'b']))
})
family('F20','Forwarding policies determine activation and order',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const a=cold('--a--|'),b=cold('-b-|'),c=cold('--a--|'),d=cold('-b-|')
 expectObservable(r.merge(a,b)).toBe('-ba--|')
 expectSubscriptions(b.subscriptions).toBe('^--!')
 expectObservable(r.concat(c,d)).toBe('--a---b-|')
 expectSubscriptions(d.subscriptions).toBe('-----^--!')
}))
family('F21','Catch switches only on error; resume also on normal completion',()=>{
 assert.deepEqual(trace(r.throwError(()=>new Error('x')).pipe(r.catchError(()=>r.of(2)))),complete(2))
 assert.deepEqual(trace(r.onErrorResumeNext(r.of(1),r.throwError(()=>new Error('x')),r.of(2))),complete(1,2))
})
family('F22','Empty completion is not failure',()=>{
 assert.deepEqual(trace(r.EMPTY.pipe(r.defaultIfEmpty(7))),complete(7))
 assert.deepEqual(trace(r.throwError(()=>new Error('x')).pipe(r.defaultIfEmpty(7))),[['E','x']])
 assert.deepEqual(trace(r.EMPTY.pipe(r.throwIfEmpty(()=>new Error('empty')))),[['E','empty']])
})
family('F23','Retry count excludes initial attempt',()=>{
 let attempts=0
 const source=r.defer(()=>{attempts++;return r.throwError(()=>new Error('x'))})
 assert.deepEqual(trace(source.pipe(r.retry(2))),[['E','x']]);assert.equal(attempts,3)
 assert.deepEqual(trace(r.of(1).pipe(r.retry(2))),complete(1))
})
family('F24','Repeat count includes initial activation, errors are not repeated',()=>{
 assert.deepEqual(trace(r.of(1).pipe(r.repeat(2))),complete(1,1))
 let attempts=0
 const source=r.defer(()=>{attempts++;return r.throwError(()=>new Error('x'))})
 assert.deepEqual(trace(source.pipe(r.repeat(2))),[['E','x']]);assert.equal(attempts,1)
})
family('F25','Quiet, trailing, sampling and leading gates have distinct decisions',()=>run(({cold,expectObservable})=>{
 const s=cold('-a-b----c----|')
 expectObservable(s.pipe(r.debounceTime(3))).toBe('------b----c-|')
 expectObservable(s.pipe(r.auditTime(3))).toBe('----b------c-|')
 expectObservable(s.pipe(r.sample(cold('--t--t---t|')))).toBe('--a--b---c---|')
 expectObservable(s.pipe(r.throttleTime(3))).toBe('-a------c----|')
}))
family('F26','Delay shifts delivery; duration completion alone does not release',()=>run(({cold,expectObservable})=>{
 expectObservable(cold('-a-b-|').pipe(r.delay(2))).toBe('---a-(b|)')
 expectObservable(cold('-a-b-|').pipe(r.delayWhen(()=>r.EMPTY))).toBe('-----|')
}))
family('F27','Absolute and relative time observations',()=>{
 const scheduler=new TestScheduler(assert.deepEqual)
 scheduler.run(({cold,expectObservable})=>{
 const source=cold('--a---b-|')
 expectObservable(source.pipe(r.timestamp(scheduler))).toBe('--a---b-|',{a:{value:'a',timestamp:2},b:{value:'b',timestamp:6}})
 expectObservable(source.pipe(r.timeInterval(scheduler),r.map(({value,interval})=>({value,interval})))).toBe('--a---b-|',{a:{value:'a',interval:2},b:{value:'b',interval:4}})
 })
})
family('F28','Deadline cancels overdue source before fallback',()=>run(({cold,expectObservable,expectSubscriptions})=>{
 const source=cold('-----a|')
 expectObservable(source.pipe(r.timeout({first:3,with:()=>r.of('fallback')}))).toBe('---(x|)',{x:'fallback'})
 expectSubscriptions(source.subscriptions).toBe('^--!')
}))
family('F29','Manual connection starts exactly one shared execution',()=>{
 let starts=0;const source=r.defer(()=>{starts++;return r.of(1)})
 const published=r.connectable(source),a=[],b=[]
 published.subscribe(v=>a.push(v));published.subscribe(v=>b.push(v))
 assert.equal(starts,0);published.connect();assert.equal(starts,1)
 assert.deepEqual(a,[1]);assert.deepEqual(b,[1])
})
family('F30','Share starts on first subscription and releases at zero',()=>{
 let starts=0,stops=0
 const shared=new r.Observable(()=>{starts++;return()=>stops++}).pipe(r.share())
 const a=shared.subscribe(),b=shared.subscribe()
 assert.equal(starts,1);a.unsubscribe();assert.equal(stops,0)
 b.unsubscribe();assert.equal(stops,1)
})
family('F31','Insert prefix and suffix at their lifecycle boundaries',()=>{
 assert.deepEqual(trace(r.of(2).pipe(r.startWith(1),r.endWith(3))),complete(1,2,3))
 assert.deepEqual(trace(r.throwError(()=>new Error('x')).pipe(r.endWith(3))),[['E','x']])
})
family('F32','Observe next; finalize also on explicit cancellation',()=>{
 const source=new r.Subject(),seen=[];let finalized=0
 const out=[],sub=source.pipe(r.tap(v=>seen.push(v)),r.finalize(()=>finalized++)).subscribe(v=>out.push(v))
 source.next(1);sub.unsubscribe();source.next(2)
 assert.deepEqual(seen,[1]);assert.deepEqual(out,[1]);assert.equal(finalized,1)
})
family('F33','Encode error as data and decode it back to termination',()=>{
 const source=r.throwError(()=>new Error('x'))
 const messages=trace(source.pipe(r.materialize()))
 assert.deepEqual(messages.map(([kind,v])=>[kind,v?.kind]),[['N','E'],['C',undefined]])
 assert.deepEqual(trace(source.pipe(r.materialize(),r.dematerialize())),[['E','x']])
})
family('F34','Activation and delivery delays have different subscriptions',()=>{
 const scheduler=new TestScheduler(assert.deepEqual)
 scheduler.run(({cold,expectObservable,expectSubscriptions})=>{
 const a=cold('-a-|'),b=cold('-a-|')
 expectObservable(a.pipe(r.subscribeOn(scheduler,3))).toBe('----a-|')
 expectSubscriptions(a.subscriptions).toBe('---^--!')
 expectObservable(b.pipe(r.observeOn(scheduler,3))).toBe('----a-|')
 expectSubscriptions(b.subscriptions).toBe('^--!')
 })
})
test('Every candidate family has one independently expected behavioral witness',()=>{
 assert.deepEqual([...witnesses.keys()].sort(),inventory.families.map(f=>f.id).sort())
})

test('Generated finite histories: cross-operator invariants, 121 inputs × 3 sizes',()=>{
 const arrays=[[]]
 for(let length=1;length<=4;length++){
   for(const a of arrays.filter(a=>a.length===length-1))
     for(const v of [0,1,2]) arrays.push([...a,v])
 }
 assert.equal(arrays.length,121)
 const values=source=>trace(source).filter(([k])=>k==='N').map(([,v])=>v)
 for(const a of arrays){
   const s=r.from(a)
   assert.deepEqual(trace(s.pipe(r.map(x=>x+1),r.map(x=>2*x))),trace(s.pipe(r.map(x=>2*(x+1)))))
   assert.deepEqual(trace(s.pipe(r.distinct(),r.distinct())),trace(s.pipe(r.distinct())))
   assert.deepEqual(trace(s.pipe(r.materialize(),r.dematerialize())),trace(s))
   const states=values(s.pipe(r.scan((x,y)=>x+y,0)))
   assert.deepEqual(values(s.pipe(r.reduce((x,y)=>x+y,0))),[states.at(-1)??0])
   for(const n of [1,2,3]){
     assert.deepEqual([...values(s.pipe(r.take(n))),...values(s.pipe(r.skip(n)))],a)
     assert.deepEqual(values(s.pipe(r.bufferCount(n))).flat(),a)
   }
 }
})
test('Counterexamples: similar names cannot imply identical boundary contracts',()=>{
 assert.deepEqual(trace(r.EMPTY.pipe(r.take(1))),complete())
 assert.equal(trace(r.EMPTY.pipe(r.first()))[0][0],'E')
 assert.deepEqual(trace(r.EMPTY.pipe(r.find(()=>true))),complete(undefined))
 assert.equal(trace(r.EMPTY.pipe(r.single()))[0][0],'E')
 assert.deepEqual(trace(r.of(1).pipe(r.pairwise())),complete())
 assert.deepEqual(trace(r.of(1).pipe(r.bufferCount(2,1))),complete([1]))
})
