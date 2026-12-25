# RD-05 — Executable family dispatchers

*RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI)*

## Purpose

The first implementations follow the `takeD` and `skipD` pattern proposed by Hans Schenker: use a discriminated policy tuple or a typed overload, dispatch to the corresponding existing RxJS operator, and leave reactive execution to the RxJS runtime. This is the consolidation stage of Stable Core, Open Behavior. It is not yet an open custom-policy engine.

```ts
export type RetryPolicy =
  | ['count', count?: number]
  | ['config', RetryConfig]
  | ['when', (errors: Observable<unknown>) => ObservableInput<unknown>]

export const retryD = <T>(...policy: RetryPolicy): MonoTypeOperatorFunction<T> => {
  switch (policy[0]) {
    case 'count': return retry(policy[1])
    case 'config': return retry(policy[1])
    case 'when': return retryWhen(policy[1])
  }
}
```

No source runs when a pipeable operator is described. Policy selection happens at description time; notifier sources, duration selectors and user functions participate during execution. Sharing, timing and cancellation follow the selected native operator. When output shape or input topology varies, use overloads rather than erase all outputs into one union. Some internal overload-dispatch implementations use `any` only behind typed public call signatures; the simple monotype and segmentation families use discriminated tuples directly. RxJS callback adapters retain its error-first callback boundary.

## Family interfaces and representative usage

Use [RD-07’s eight Responsibility Areas](../research/RD-07-RESPONSIBILITY-AREAS.md#eight-responsibility-areas) to find a family by the decision you need to make. The family IDs below link that teaching model to the current implementations. See [RD-08](../research/RD-08-OPERATOR-COMPOSITION.md) for two workflows that compose these families and test which actions reach the consumer.

Import from `src/index.ts` in the project, or compile and use `dist/index.js` (this is a private research project, not a published npm library).

| Family | Implementation | Representative policy forms |
| --- | --- | --- |
| F01 | [fromD](../src/families/source.ts) | `fromD('input', array)`, `fromD('event', target, 'click')`, `fromD('pattern', add, remove)`, `fromD('scheduled', source, scheduler)`, `fromD('pairs', record)`, `fromD('callback', fn)`, `fromD('nodeCallback', fn)` |
| F02 | [generateD](../src/families/source.ts) | `generateD('values', 1, 2)`, `generateD('range', 1, 5)`, `generateD('state', 0, condition, iterate)` |
| F03 | [clockD](../src/families/source.ts) | `clockD('once', 500)`, `clockD('periodic', 1000)`, `clockD('after', 500, 1000)`, `clockD('frames')` |
| F04 | [sourceD](../src/families/source.ts) | `sourceD('defer', factory)`, `sourceD('if', predicate, yes$, no$)`, `sourceD('using', resourceFactory, sourceFactory)` |
| F05 | [emptyD](../src/families/source.ts) | `emptyD('complete')`, `emptyD('never')`, `emptyD('error', factory)` |
| F06 | [mapD](../src/families/values.ts) | `mapD('project', f)`, `mapD('constant', value)`, `mapD('key', key)`, `mapD('path', 'a', 'b')` |
| F07 | [filterD](../src/families/values.ts) | `filterD('predicate', p)`, `filterD('none')`, `filterD('partition', source$, p)` |
| F08 | [takeD](../src/take-skip/index.ts) | `takeD('count', 5)`, `takeD('last', 2)`, `takeD('while', p, true)`, `takeD('until', stop$)`, `takeD('first', p)`, `takeD('lastMatch', p)`, `takeD('position', 3)` |
| F09 | [skipD](../src/take-skip/index.ts) | `skipD('count', 5)`, `skipD('last', 2)`, `skipD('while', p)`, `skipD('until', start$)` |
| F10 | [distinctD](../src/families/values.ts) | `distinctD('all', key, flush$)`, `distinctD('consecutive', compare, key)`, `distinctD('key', 'id')` |
| F11 | [quantifyD](../src/families/values.ts) | `quantifyD('every', p)`, `quantifyD('find', p)`, `quantifyD('findIndex', p)`, `quantifyD('empty')`, `quantifyD('single', p)`, `quantifyD('equal', other$)` |
| F12 | [aggregateD](../src/families/values.ts) | `aggregateD('scan', reducer, seed)`, `aggregateD('reduce', reducer, seed)`, `aggregateD('count')`, `aggregateD('min')`, `aggregateD('max')`, `aggregateD('array')` |
| F13 | [scanD](../src/families/values.ts) | `scanD('merge', accumulator, seed, 1)`, `scanD('switch', accumulator, seed)` |
| F14 | [bufferD](../src/families/segmentation.ts) | `bufferD('signal', close$)`, `bufferD('count', 5, 2)`, `bufferD('time', 1000, 500, 20, scheduler)`, `bufferD('toggle', open$, close)`, `bufferD('when', close)`, `bufferD('pairwise')` |
| F15 | [windowD](../src/families/segmentation.ts) | Same five boundary policies as bufferD (excluding pairwise); produces live Observable chunks |
| F16 | [groupD](../src/families/segmentation.ts) | `groupD(x => x.id)` (native groupBy alias) |
| F17 | [flattenD](../src/families/coordination.ts) | `flattenD('merge', project, 2)`, `flattenD('concat', project)`, `flattenD('switch', project)`, `flattenD('exhaust', project)`, `flattenD('mergeAll', 2)`, `flattenD('concatAll')`, `flattenD('switchAll')`, `flattenD('exhaustAll')`, `flattenD('mergeTo', branch$)`, `flattenD('concatTo', branch$)`, `flattenD('switchTo', branch$)` |
| F18 | [expandD](../src/families/segmentation.ts) | `expandD(project, 1)` (native expand alias) |
| F19 | [combineD](../src/families/coordination.ts) | `combineD('latest', [a$, b$])`, `combineD('zip', [a$, b$])`, `combineD('final', {a: a$, b: b$})`, `combineD('latestWith', b$)`, `combineD('zipWith', b$)`, `combineD('primaryWith', b$)`, `combineD('latestAll')`, `combineD('zipAll')` |
| F20 | [forwardD](../src/families/coordination.ts) | `forwardD('merge', [a$, b$], 2)`, `forwardD('concat', [a$, b$])`, `forwardD('race', [a$, b$])`, `forwardD('mergeWith', b$)`, `forwardD('concatWith', b$)`, `forwardD('raceWith', b$)` |
| F21 | [errorD](../src/families/lifetime.ts) | `errorD('catch', () => of([]))`, `errorD('resumeWith', fallback$)`, `errorD('resume', a$, b$)`, `errorD('throw', factory)` (creation convenience) |
| F22 | [defaultIf](../src/fallback/index.ts) / [fallbackD](../src/families/lifetime.ts) | `defaultIf('error', [])`, `fallbackD('empty', value)`, `fallbackD('throwIfEmpty', factory)`, `fallbackD('default', ['empty','error'], value)` |
| F23 | [retryD](../src/families/lifetime.ts) | `retryD('count', 3)`, `retryD('config', {count: 3, delay: 1000})`, `retryD('when', notifier)` |
| F24 | [repeatD](../src/families/lifetime.ts) | `repeatD('count', 3)`, `repeatD('config', {count: 3, delay: 1000})`, `repeatD('when', notifier)` |
| F25 | [gateD and convenience names](../src/families/time.ts) | `gateD('debounce', 'time', 300)`, `gateD('sample', 'signal', tick$)`, `auditD('duration', selector)`, `throttleD('time', 1000, scheduler, config)`, `debounceD('duration', selector)`, `sampleD('time', 500)` |
| F26 | [delayD](../src/families/time.ts) | `delayD('time', 500)`, `delayD('when', durationSelector)` |
| F27 | [timeD](../src/families/time.ts) | `timeD('timestamp')`, `timeD('interval', scheduler)` |
| F28 | [timeoutD](../src/families/time.ts) | `timeoutD('time', 1000)`, `timeoutD('config', {first: 1000, with: () => backup$})`, `timeoutD('with', 1000, backup$)` |
| F29 | [publishD](../src/families/distribution.ts) | `publishD('plain')`, `publishD('behavior', seed)`, `publishD('last')`, `publishD('replay', 1)`, `publishD('multicast', connector)`, `publishD('scoped', selector, config)`, `publishD('select', selector)`, `publishD('manual', source$)` |
| F30 | [shareD](../src/families/distribution.ts) | `shareD('live', config)`, `shareD('replay', {bufferSize: 1, refCount: true})`, `shareD('refCount')` |
| F31 | [insertD](../src/families/communication.ts) | `insertD('start', initial)`, `insertD('end', final)`, `insertD('startScheduled', scheduler, initial)`, `insertD('endScheduled', scheduler, final)` |
| F32 | [effectD](../src/families/communication.ts) | `effectD('tap', observer)`, `effectD('finalize', cleanup)` |
| F33 | [notificationD](../src/families/communication.ts) | `notificationD('encode')`, `notificationD('decode')` |
| F34 | [scheduleD](../src/families/communication.ts) | `scheduleD('activate', scheduler, 10)`, `scheduleD('deliver', scheduler, 10)` |

## Deliberate scope and semantic boundaries

- Every candidate family has an executable representative API and tests. This is not a drop-in replacement for every RxJS 7.8.2 overload. Deprecated result selectors, arbitrary legacy `thisArg` overloads, scheduler overload variations, Node/jQuery event-target typings, callback result-selector overloads, special BooleanConstructor overloads, selector forms of multicast/publishReplay and several legacy static call syntaxes are not exhaustively exposed. Use the native API for these until needed. Legacy aliases are represented by their modern/normalized policy, not new redundant dispatch labels.
- The native singleton families groupBy and expand already expose the desired behavior: groupD and expandD are typed aliases. No redesign is necessary inside those mechanisms.
- Preserve static versus pipeable roles and typed outputs. For example, `combineD('latest', [a$,b$])` creates an Observable, whereas `combineD('latestWith', b$)` returns an operator. `filterD('partition', source$, p)` returns two Observable descriptions rather than an ordinary pipeable operator.
- `publishD('plain')` (and legacy publish variants) returns a connectable-producing function. Use direct application, e.g. `publishD<number>('plain')(source$).connect()`, because RxJS's own `pipe` signature widens the specialized Observable return type. `publishD('manual', source$)` returns the native modern Connectable. The `refCount` policy requires a legacy ref-count-compatible ConnectableObservable. `shareD('replay', 1)` preserves native refCount defaults; use explicit config when cancellation at zero matters.
- `takeD('last', 2)` retains a suffix, while `takeD('lastMatch', predicate)` asserts the last match; `first` and `position` likewise preserve native error/default behavior. Providing an explicit undefined fallback differs from omitting it.
- Native `defaultIfEmpty` can emit function values literally; use `fallbackD('empty', fn)` for that case. The existing enhanced defaultIf interprets a function fallback as a lazy factory.
- Retain native semantics for retry/repeat counts, buffers/windows, timeout and time observation. D means dynamic policy selection at description, not hot-swapping the selected strategy during execution.
- Stable Core, Open Behavior remains a research direction: the current discriminants are closed sets. Typed custom policy extensions without core modification require a later design and separate independent verification.

## Verification

[RD-06 — Family, Strategy, Parameter and Invariants](../research/RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md) compares 12 of these families with a narrower set of overloads. Run `npm run test:rd-06` for the shared properties, timed examples and type checks. RD-05 keeps its original exports.

```bash
npm ci
npm test
```

The strict TypeScript build compiles `src/families/types.ts`, including positive output-inference examples and negative policy/parameter checks. [generalized-families.test.mjs](../tests/generalized-families.test.mjs) exercises the dispatchers across all 34 candidate families: fixed and dynamic controls, static and pipeable roles, typed output shapes, virtual-time traces, errors, resource teardown, and shared connection ownership. At the RD-05 revision, 104 tests passed (69 prior tests + 35 implementation tests). The tests are finite witnesses, not exhaustive equivalence across all native overloads or custom extensions.
