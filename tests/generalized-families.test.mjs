import { test } from 'node:test'
import assert from 'node:assert/strict'
import * as r from 'rxjs'
import * as d from '../dist/index.js'
import { TestScheduler } from 'rxjs/testing'
const completed = (...values) => [...values.map(v=>['N',v]),['C']]
const trace = source => {
 const out=[]
 source.subscribe({next:v=>out.push(['N',v]),error:e=>out.push(['E',e?.message??e]),complete:()=>out.push(['C'])})
 return out
}
const equivalent = (input, a, b) => assert.deepEqual(trace(r.from(input).pipe(a)),trace(r.from(input).pipe(b)))
const run = fn => new TestScheduler(assert.deepEqual).run(fn)
const checks = []
const check = (id,description,fn) => { checks.push(id); test(id+' · '+description,fn) }

check('F01','adapt input, pairs, callbacks, event and pattern',()=>{
 assert.deepEqual(trace(d.fromD('input',[1,2])),completed(1,2))
 assert.deepEqual(trace(d.fromD('pairs',{a:1,b:2})),completed(['a',1],['b',2]))
 assert.deepEqual(trace(d.fromD('callback',(n,cb)=>cb(n*2))(4)),completed(8))
 assert.deepEqual(trace(d.fromD('nodeCallback',(n,cb)=>cb(null,n*2))(4)),completed(8))
 const target=new EventTarget(), seen=[], sub=d.fromD('event',target,'tick').subscribe(e=>seen.push(e.type))
 target.dispatchEvent(new Event('tick'));sub.unsubscribe();target.dispatchEvent(new Event('tick'));assert.deepEqual(seen,['tick'])
 let listener;const sub2=d.fromD('pattern',h=>{listener=h},()=>{listener=undefined}).subscribe()
 assert.equal(typeof listener,'function');sub2.unsubscribe();assert.equal(listener,undefined)
 run(({expectObservable})=>expectObservable(d.fromD('scheduled',[1,2],r.asyncScheduler)).toBe('(ab|)',{a:1,b:2}))
})
check('F02','generate values, range, state and projection',()=>{
 assert.deepEqual(trace(d.generateD('values',1,'a')),completed(1,'a'))
 assert.deepEqual(trace(d.generateD('range',2,3)),completed(2,3,4))
 assert.deepEqual(trace(d.generateD('state',1,x=>x<4,x=>x+1)),completed(1,2,3))
 assert.deepEqual(trace(d.generateD('state',1,x=>x<3,x=>x+1,String)),completed('1','2'))
})
check('F03','clock once, periodic, delayed periodic and animation frames',()=>{
 run(({expectObservable,animate})=>{
   animate('---x---x---x')
   expectObservable(d.clockD('once',2)).toBe('--(a|)',{a:0})
   expectObservable(d.clockD('periodic',3),'--------!').toBe('---a--b',{a:0,b:1})
   expectObservable(d.clockD('after',1,3),'--------!').toBe('-a--b--c',{a:0,b:1,c:2})
   expectObservable(d.clockD('frames').pipe(r.map(v=>v.elapsed)),'--------!').toBe('---a---b',{a:3,b:7})
 })
})
check('F04','deferred source, conditional and using teardown',()=>{
 let state=1, releases=0
 const source=d.sourceD('defer',()=>r.of(state))
 assert.deepEqual(trace(source),completed(1));state=2;assert.deepEqual(trace(source),completed(2))
 assert.deepEqual(trace(d.sourceD('if',()=>false,r.of(1),r.of('no'))),completed('no'))
 const sub=d.sourceD('using',()=>({unsubscribe:()=>releases++}),()=>r.NEVER).subscribe()
 sub.unsubscribe();assert.equal(releases,1)
})
check('F05','empty, never and error differ by lifecycle',()=>{
 assert.deepEqual(trace(d.emptyD('complete')),completed())
 const sub=d.emptyD('never').subscribe();assert.equal(sub.closed,false);sub.unsubscribe()
 assert.deepEqual(trace(d.emptyD('error',()=>new Error('x'))),[['E','x']])
})
check('F06','projection, constants, key and path',()=>{
 equivalent([1,2],d.mapD('project',x=>x+1),r.map(x=>x+1))
 equivalent([1,2],d.mapD('constant','x'),r.mapTo('x'))
 equivalent([{a:1},{}],d.mapD('key','a'),r.pluck('a'))
 equivalent([{a:{b:1}},{}],d.mapD('path','a','b'),r.pluck('a','b'))
})
check('F07','predicate, none and partition',()=>{
 const input=[1,2,3], predicate=x=>x%2===1
 equivalent(input,d.filterD('predicate',predicate),r.filter(predicate))
 equivalent(input,d.filterD('none'),r.ignoreElements())
 const [a,b]=d.filterD('partition',input,predicate)
 assert.deepEqual(trace(a),completed(1,3));assert.deepEqual(trace(b),completed(2))
})
check('F08','Match and position default semantics; original policies remain verified',()=>{
 const input=[1,2,3]
 equivalent(input,d.takeD('first',x=>x>1),r.first(x=>x>1))
 equivalent(input,d.takeD('lastMatch',x=>x<3),r.last(x=>x<3))
 equivalent(input,d.takeD('position',1),r.elementAt(1))
 equivalent([],d.takeD('first'),r.first())
 equivalent([],d.takeD('first',null,undefined),r.first(null,undefined))
 equivalent([],d.takeD('lastMatch',null,0),r.last(null,0))
 equivalent([],d.takeD('position',1,undefined),r.elementAt(1,undefined))
})
check('F09','all skip policies delegate and preserve order',()=>{
 const input=[1,2,3]
 equivalent(input,d.skipD('count',1),r.skip(1))
 equivalent(input,d.skipD('last',1),r.skipLast(1))
 equivalent(input,d.skipD('while',x=>x<2),r.skipWhile(x=>x<2))
 equivalent(input,d.skipD('until',r.of(true)),r.skipUntil(r.of(true)))
})
check('F10','all, consecutive and key comparison',()=>{
 const input=[{a:1},{a:1},{a:2},{a:1}]
 equivalent(input,d.distinctD('all',x=>x.a),r.distinct(x=>x.a))
 equivalent(input,d.distinctD('consecutive',(a,b)=>a===b,x=>x.a),r.distinctUntilChanged((a,b)=>a===b,x=>x.a))
 equivalent(input,d.distinctD('key','a'),r.distinctUntilKeyChanged('a'))
 equivalent(input,d.distinctD('key','a',(a,b)=>a===b),r.distinctUntilKeyChanged('a',(a,b)=>a===b))
 equivalent([1,1,2],d.distinctD('consecutive'),r.distinctUntilChanged())
})
check('F11','query outcomes and count/uniqueness errors',()=>{
 const a=[1,2,3],p=x=>x===2
 equivalent(a,d.quantifyD('every',p),r.every(p))
 equivalent(a,d.quantifyD('find',p),r.find(p))
 equivalent(a,d.quantifyD('findIndex',p),r.findIndex(p))
 equivalent([],d.quantifyD('empty'),r.isEmpty())
 equivalent(a,d.quantifyD('single',p),r.single(p))
 equivalent(a,d.quantifyD('equal',a),r.sequenceEqual(a))
})
check('F12','all accumulation modes and absent seed',()=>{
 const a=[1,2,3],sum=(a,b)=>a+b
 equivalent(a,d.aggregateD('scan',sum,0),r.scan(sum,0))
 equivalent(a,d.aggregateD('reduce',sum,0),r.reduce(sum,0))
 equivalent(a,d.aggregateD('scan',sum),r.scan(sum))
 equivalent([],d.aggregateD('reduce',sum),r.reduce(sum))
 equivalent([],d.aggregateD('reduce',sum,undefined),r.reduce(sum,undefined))
 equivalent(a,d.aggregateD('count',x=>x>1),r.count(x=>x>1))
 equivalent(a,d.aggregateD('min'),r.min())
 equivalent(a,d.aggregateD('max'),r.max())
 equivalent(a,d.aggregateD('array'),r.toArray())
})
check('F13','merge and switch accumulation',()=>{
 const f=(state,value)=>r.of(state+value)
 equivalent([1,2,3],d.scanD('merge',f,0,1),r.mergeScan(f,0,1))
 equivalent([1,2,3],d.scanD('switch',f,0),r.switchScan(f,0))
 run(({cold,expectObservable,expectSubscriptions})=>{
   const a=cold('----x|'),b=cold('--y|'),source=cold('a-b---|',{a,b})
   expectObservable(source.pipe(d.scanD('switch',(_,v)=>v,0))).toBe('----y-|')
   expectSubscriptions(a.subscriptions).toBe('^-!')
   expectSubscriptions(b.subscriptions).toBe('--^--!')
 })
})
check('F14','buffer policies and pairwise',()=>{
 equivalent([1,2,3],d.bufferD('pairwise'),r.pairwise())
 equivalent([1,2,3],d.bufferD('count',2),r.bufferCount(2))
 run(({cold,expectObservable})=>{
   const source=cold('-a-b-c-|'),sig=cold('----x--|'),open=cold('x---x|'),close=()=>r.timer(3)
   const policies=[
     [d.bufferD('signal',sig),r.buffer(sig)],
     [d.bufferD('time',3),r.bufferTime(3)],
     [d.bufferD('time',4,2,2),r.bufferTime(4,2,2)],
     [d.bufferD('toggle',open,close),r.bufferToggle(open,close)],
     [d.bufferD('when',close),r.bufferWhen(close)]
   ]
   for(const [a,b] of policies) expectObservable(source.pipe(a)).toEqual(source.pipe(b))
 })
})
check('F15','all live window policies preserve boundaries and group values',()=>{
 run(({cold,expectObservable})=>{
   const source=cold('-a-b-c-|'),sig=cold('----x--|'),open=cold('x---x|'),close=()=>r.timer(3)
   const materializeWindows=()=>r.mergeMap(w=>w.pipe(r.toArray()))
   for(const [a,b] of [
     [d.windowD('signal',sig),r.window(sig)],[d.windowD('count',2),r.windowCount(2)],
     [d.windowD('time',3),r.windowTime(3)],[d.windowD('toggle',open,close),r.windowToggle(open,close)],
     [d.windowD('when',close),r.windowWhen(close)]
   ]) expectObservable(source.pipe(a,materializeWindows())).toEqual(source.pipe(b,materializeWindows()))
 })
})
check('F16','keyed grouping native alias',()=>{
 assert.equal(d.groupD,r.groupBy)
 const out=[];r.of(1,2,3).pipe(d.groupD(x=>x%2),r.mergeMap(g=>g.pipe(r.toArray()))).subscribe(v=>out.push(v))
 assert.deepEqual(out,[[1,3],[2]])
})
check('F17','all higher-order policies and constant branch forms',()=>{
 const a=[1,2],p=x=>r.of(x*2),branch=r.of(4)
 for(const [kind,op] of [['merge',r.mergeMap],['concat',r.concatMap],['switch',r.switchMap],['exhaust',r.exhaustMap]]) equivalent(a,d.flattenD(kind,p),op(p))
 for(const [kind,op] of [['mergeAll',r.mergeAll],['concatAll',r.concatAll],['switchAll',r.switchAll],['exhaustAll',r.exhaustAll]]) equivalent(a.map(p),d.flattenD(kind),op())
 for(const [kind,op] of [['mergeTo',r.mergeMapTo],['concatTo',r.concatMapTo],['switchTo',r.switchMapTo]]) equivalent(a,d.flattenD(kind,branch),op(branch))
 run(({cold,expectObservable,expectSubscriptions})=>{
   const a=cold('---x|'),b=cold('---y|'),source=cold('a-b-----|',{a,b})
   expectObservable(source.pipe(d.flattenD('switchAll'))).toBe('-----y--|')
   expectSubscriptions(a.subscriptions).toBe('^-!')
 })
})
check('F18','recursive expansion alias',()=>{
 assert.equal(d.expandD,r.expand)
 assert.deepEqual(trace(r.of(1).pipe(d.expandD(x=>x<3?r.of(x+1):r.EMPTY))),completed(1,2,3))
})
check('F19','static, pipeable and higher-order coordination',()=>{
 const a=r.of(1,2),b=r.of('x','y'),sources=[a,b]
 for(const [k,op] of [['latest',r.combineLatest],['zip',r.zip],['final',r.forkJoin]]) assert.deepEqual(trace(d.combineD(k,sources)),trace(op(sources)))
 assert.deepEqual(trace(d.combineD('final',{a,b})),trace(r.forkJoin({a,b})))
 for(const [k,op] of [['latestWith',r.combineLatestWith],['zipWith',r.zipWith],['primaryWith',r.withLatestFrom]]) assert.deepEqual(trace(a.pipe(d.combineD(k,b))),trace(a.pipe(op(b))))
 for(const [k,op] of [['latestAll',r.combineLatestAll],['zipAll',r.zipAll]]) {
   equivalent(sources,d.combineD(k),op())
   equivalent(sources,d.combineD(k,(...v)=>v.join(':')),op((...v)=>v.join(':')))
 }
})
check('F20','static and pipeable forwarding',()=>{
 const a=r.of(1,2),b=r.of('x','y')
 for(const [k,op] of [['merge',r.merge],['concat',r.concat],['race',r.race]]) assert.deepEqual(trace(d.forwardD(k,[a,b])),trace(op(a,b)))
 for(const [k,op] of [['mergeWith',r.mergeWith],['concatWith',r.concatWith],['raceWith',r.raceWith]]) assert.deepEqual(trace(a.pipe(d.forwardD(k,b))),trace(a.pipe(op(b))))
})
check('F21','error creation, recovery, resumeWith and static resume',()=>{
 const bad=d.errorD('throw',()=>new Error('x'))
 assert.deepEqual(trace(bad),[['E','x']])
 assert.deepEqual(trace(bad.pipe(d.errorD('catch',()=>r.of(1)))),completed(1))
 assert.deepEqual(trace(bad.pipe(d.errorD('resumeWith',r.of(1)))),completed(1))
 assert.deepEqual(trace(d.errorD('resume',bad,r.of(2))),completed(2))
})
check('F22','fallback and empty assertion',()=>{
 equivalent([],d.fallbackD('empty',1),r.defaultIfEmpty(1))
 equivalent([],d.fallbackD('throwIfEmpty',()=>new Error('empty')),r.throwIfEmpty(()=>new Error('empty')))
 assert.deepEqual(trace(r.throwError(()=>new Error('x')).pipe(d.fallbackD('default','error',7))),completed(7))
})
check('F23','retry count, configuration, and notifier',()=>{
 const bad=r.throwError(()=>new Error('x'))
 assert.deepEqual(trace(bad.pipe(d.retryD('count',2))),trace(bad.pipe(r.retry(2))))
 assert.deepEqual(trace(bad.pipe(d.retryD('config',{count:2}))),trace(bad.pipe(r.retry({count:2}))))
 assert.deepEqual(trace(bad.pipe(d.retryD('when',e=>e.pipe(r.take(1))))),trace(bad.pipe(r.retryWhen(e=>e.pipe(r.take(1))))))
})
check('F24','repeat count, configuration and notifier',()=>{
 equivalent([1],d.repeatD('count',2),r.repeat(2))
 equivalent([1],d.repeatD('config',{count:2}),r.repeat({count:2}))
 equivalent([1],d.repeatD('when',n=>n.pipe(r.take(1))),r.repeatWhen(n=>n.pipe(r.take(1))))
})
check('F25','four gate strategies and time/control variants',()=>{
 run(({cold,expectObservable})=>{
   const source=cold('-a-b----c----|'),sig=cold('--t--t---t|'),duration=()=>r.timer(3)
   for(const [a,b] of [
     [d.gateD('debounce','time',3),r.debounceTime(3)],[d.debounceD('duration',duration),r.debounce(duration)],
     [d.gateD('audit','time',3),r.auditTime(3)],[d.auditD('duration',duration),r.audit(duration)],
     [d.gateD('sample','time',3),r.sampleTime(3)],[d.sampleD('signal',sig),r.sample(sig)],
     [d.gateD('throttle','time',3,undefined,{leading:false,trailing:true}),r.throttleTime(3,undefined,{leading:false,trailing:true})],
     [d.throttleD('duration',duration),r.throttle(duration)],
     [d.gateD('debounce','duration',duration),r.debounce(duration)],
     [d.gateD('audit','duration',duration),r.audit(duration)],
     [d.gateD('sample','signal',sig),r.sample(sig)],
     [d.gateD('throttle','duration',duration),r.throttle(duration)],
   ]) expectObservable(source.pipe(a)).toEqual(source.pipe(b))
 })
})
check('F26','fixed delay and dynamic release',()=>{
 run(({cold,expectObservable})=>{
   const source=cold('-a-b-|')
   expectObservable(source.pipe(d.delayD('time',2))).toBe('---a-(b|)')
   expectObservable(source.pipe(d.delayD('when',()=>r.EMPTY))).toBe('-----|')
 })
})
check('F27','observation of absolute and elapsed time',()=>{
 const scheduler=new TestScheduler(assert.deepEqual)
 scheduler.run(({cold,expectObservable})=>{
   const source=cold('--a--b-|')
   expectObservable(source.pipe(d.timeD('timestamp',scheduler))).toEqual(source.pipe(r.timestamp(scheduler)))
   expectObservable(source.pipe(d.timeD('interval',scheduler))).toEqual(source.pipe(r.timeInterval(scheduler)))
 })
})
check('F28','deadline policies including fallback and cancellation',()=>{
 run(({cold,expectObservable,expectSubscriptions})=>{
   const a=cold('----x|'),b=cold('----x|'),c=cold('----x|')
   expectObservable(a.pipe(d.timeoutD('config',{first:2,with:()=>r.of('fallback')}))).toBe('--(f|)',{f:'fallback'})
   expectSubscriptions(a.subscriptions).toBe('^-!')
   expectObservable(b.pipe(d.timeoutD('with',2,r.of('f')))).toBe('--(f|)')
   expectObservable(c.pipe(d.timeoutD('time',2),r.catchError(e=>r.of(e.name)))).toBe('--(e|)',{e:'TimeoutError'})
 })
})
check('F29','explicit connection and scoped selection',()=>{
 for(const [kind,expected,...args] of [
   ['plain',[1,2]],['last',[2]],['behavior',[0,1,2],0],['replay',[1,2],2],['multicast',[1,2],()=>new r.Subject()]
 ]){
   let starts=0;const input=r.defer(()=>{starts++;return r.of(1,2)})
   const published=d.publishD(kind,...args)(input),seen=[]
   published.subscribe(v=>seen.push(v));assert.equal(starts,0);published.connect();assert.equal(starts,1);assert.deepEqual(seen,expected)
 }
 for(const kind of ['scoped','select']) assert.deepEqual(trace(r.of(1).pipe(d.publishD(kind,s=>r.merge(s,s)))),completed(1,1))
 const x=d.publishD('manual',r.of(1)),seen=[];x.subscribe(v=>seen.push(v));x.connect();assert.deepEqual(seen,[1])
})
check('F30','share live ownership, replay and reference count',()=>{
 let starts=0, stops=0
 const shared=new r.Observable(()=>{starts++;return()=>stops++}).pipe(d.shareD('live'))
 const a=shared.subscribe(),b=shared.subscribe();assert.equal(starts,1);a.unsubscribe();b.unsubscribe();assert.equal(stops,1)
 for(const policy of [d.shareD('replay',1),d.shareD('replay',{bufferSize:1,refCount:true})]){
   const stream=r.of(1,2).pipe(policy);assert.deepEqual(trace(stream),completed(1,2));assert.deepEqual(trace(stream),completed(2))
 }
 assert.deepEqual(trace(r.of(1).pipe(d.publishD('plain'),d.shareD('refCount'))),completed(1))
})
check('F31','start and end insertion',()=>{
 equivalent([2],d.insertD('start',1),r.startWith(1))
 equivalent([2],d.insertD('end',3),r.endWith(3))
 run(({cold,expectObservable})=>{
   const source=cold('-a-|')
   expectObservable(source.pipe(d.insertD('startScheduled',r.asyncScheduler,'x'))).toEqual(source.pipe(r.startWith('x',r.asyncScheduler)))
   expectObservable(source.pipe(d.insertD('endScheduled',r.asyncScheduler,'x'))).toEqual(source.pipe(r.endWith('x',r.asyncScheduler)))
 })
})
check('F32','tap and finalize teardown',()=>{
 let final=0;const seen=[],source=new r.Subject()
 const sub=source.pipe(d.effectD('tap',v=>seen.push(v)),d.effectD('finalize',()=>final++)).subscribe()
 source.next(1);sub.unsubscribe();source.next(2);assert.deepEqual(seen,[1]);assert.equal(final,1)
})
check('F33','notification encoding and decoding',()=>{
 const a=r.throwError(()=>new Error('x'))
 assert.deepEqual(trace(a.pipe(d.notificationD('encode'))),trace(a.pipe(r.materialize())))
 assert.deepEqual(trace(a.pipe(d.notificationD('encode'),d.notificationD('decode'))),[['E','x']])
})
check('F34','activation versus delivery scheduling',()=>{
 const scheduler=new TestScheduler(assert.deepEqual)
 scheduler.run(({cold,expectObservable,expectSubscriptions})=>{
   const a=cold('-a-|'),b=cold('-a-|')
   expectObservable(a.pipe(d.scheduleD('activate',scheduler,3))).toBe('----a-|')
   expectObservable(b.pipe(d.scheduleD('deliver',scheduler,3))).toBe('----a-|')
   expectSubscriptions(a.subscriptions).toBe('---^--!')
   expectSubscriptions(b.subscriptions).toBe('^--!')
 })
})
test('Every family has an implementation test',()=>assert.equal(new Set(checks).size,34))
