# RD-04 — Discovering fundamental operator families

*RxJS 7.8.2 · Stable Core, Open Behavior · Hans Schenker and ChatGPT (OpenAI) · 24 December 2026*

> **Follow-up:** [RD-05 — Executable family dispatchers](../docs/IMPLEMENTATION-GUIDE.md) implements initial prototypes for all 34 candidates after this discovery study. The historical design and scope described below remain the RD-04 baseline.

## Finding

**114 pipeable names → 29 candidate families with pipeable members.** Including source creation and static coordination gives **144 name/role entries → 34 candidate families** (five creation-only, 29 with pipeable members).

These are discovery results under a declared inventory and granularity, not a minimality proof, a finished replacement API or a claim that every member shares one implementation. The grouping is an evidence-informed working hypothesis. A family is defined by a stable responsibility; policies determine decisions within that responsibility, and parameters specialize them.

## 1. Discovery — inventory before grouping

The pinned npm dependency is the authority. [inventory.mjs](inventory.mjs) reads the public runtime exports of `rxjs/operators` and the root source export declarations, then checks the root runtime bindings, version, completeness, exclusivity and exact function aliases. It does not import RxJS private implementation APIs.

| Measurement | Count |
| --- | ---: |
| Root pipeable exports | 107 |
| Pipeable subpath exports | 113 |
| Distinct public pipeable names across both entry points | 114 |
| Distinct exported pipeable function identities | 110 |
| Root creation/static functions, including animationFrames | 28 |
| Root source constants (EMPTY, NEVER) | 2 |
| Classified entries by name and role (114 + 28 + 2) | 144 |
| Names also used for static operations | 7 |
| Candidate families with pipeable members | 29 |
| Creation-only families | 5 |
| Total candidate families | 34 |

The four exact pipeable alias groups are `combineAll / combineLatestAll`, `exhaust / exhaustAll`, `flatMap / mergeMap`, and the subpath `onErrorResumeNext` / root `onErrorResumeNextWith`. Identity here means the same function reference in the installed CJS package, not equivalence between all distinct functions. The static names `combineLatest`, `concat`, `merge`, `onErrorResumeNext`, `partition`, `race`, `zip` also have pipeable versions; their roles are recorded separately, not deduplicated by spelling.

The source count includes deprecated exports and callback-binding factories. Observable, Subject, Subscription, schedulers, utilities, conversions to Promise, types, errors and configuration are infrastructure, not operator-family entries. The additional domain entry points `rxjs/ajax`, `rxjs/fetch` and `rxjs/webSocket` are listed separately in the inventory; HTTP adapters belong conceptually to F01, whereas the duplex WebSocket adapter requires its own port contract. Deep/internal exports are excluded. The inventory tests check these assumptions against the installed version.

- [Complete alphabetical inventory and public entry points](INVENTORY.md)
- [Machine-readable full inventory](inventory.json)
- [Candidate family contracts, policy choices, parameters and limitations](family-candidates.tsv)

### Discovery criteria

For every operation ask:

1. What source or inputs flow through it? Does it create a source, transform one, connect several or produce branches?
2. What responsibility does it own? What decision changes when a value or control signal arrives?
3. What must be remembered, when may output be emitted, and what must happen on error, completion or cancellation?
4. Who owns the execution, and is it private or shared?
5. Does varying only a parameter or policy retain the responsibility and output topology? If not, record a sibling family or a distinct contract.

The working taxonomy assigns every entry exactly one primary family, with overlaps described rather than ignored. Every family has a representative behavior and a boundary where careless generalization would fail.

## 2. Design — candidate family map

The names below are proposals (D = Dynamic, referring to explicit policy selection); only the existing initial prototypes are implemented. A family can have typed role-dependent entry points or facade names. One family therefore does not necessarily mean one JavaScript function with an enormous union of return types.

| ID | Responsibility | Candidate | Pipeable names | Static names/constants |
| --- | --- | --- | ---: | ---: |
| F01 | Source adaptation | `fromD` | 0 | 7 |
| F02 | Sequence generation | `generateD` | 0 | 3 |
| F03 | Clock sources | `clockD` | 0 | 3 |
| F04 | Source selection and ownership | `sourceD` | 0 | 3 |
| F05 | No-value sources | `emptyD` | 0 | 5 |
| F06 | Value projection | `mapD` | 3 | 0 |
| F07 | Value admission and routing | `filterD` | 3 | 1 |
| F08 | Retention | `takeD` | 7 | 0 |
| F09 | Omission | `skipD` | 4 | 0 |
| F10 | Duplicate suppression | `distinctD` | 3 | 0 |
| F11 | Sequence queries | `quantifyD` | 6 | 0 |
| F12 | Accumulation | `aggregateD` | 6 | 0 |
| F13 | Asynchronous accumulation | `scanD` | 2 | 0 |
| F14 | Batch segmentation | `bufferD` | 6 | 0 |
| F15 | Live segmentation | `windowD` | 5 | 0 |
| F16 | Keyed segmentation | `groupD` | 1 | 0 |
| F17 | Higher-order flattening | `flattenD` | 13 | 0 |
| F18 | Recursive expansion | `expandD` | 1 | 0 |
| F19 | Value coordination | `combineD` | 8 | 3 |
| F20 | Source forwarding | `forwardD` | 6 | 3 |
| F21 | Error recovery | `errorD` | 3 | 1 |
| F22 | Fallback and empty assertion | `defaultIf` | 2 | 0 |
| F23 | Error reactivation | `retryD` | 2 | 0 |
| F24 | Completion reactivation | `repeatD` | 2 | 0 |
| F25 | Emission gates | `gateD` | 8 | 0 |
| F26 | Delivery delay | `delayD` | 2 | 0 |
| F27 | Time observation | `timeD` | 2 | 0 |
| F28 | Deadline enforcement | `timeoutD` | 2 | 0 |
| F29 | Explicit and scoped distribution | `publishD` | 6 | 1 |
| F30 | Subscription-driven distribution | `shareD` | 3 | 0 |
| F31 | Boundary insertion | `insertD` | 2 | 0 |
| F32 | Observation and teardown effects | `effectD` | 2 | 0 |
| F33 | Protocol representation | `notificationD` | 2 | 0 |
| F34 | Execution scheduling | `scheduleD` | 2 | 0 |

### Candidate contracts: strategy, policy and parameterization

#### F01 — Source adaptation

**Base responsibility:** Expose occurrences from existing data or event sources as an Observable description; respect adapter teardown.

**Members:** `from` (static/source), `fromEvent` (static/source), `fromEventPattern` (static/source), `bindCallback` (static/source), `bindNodeCallback` (static/source), `pairs` (static/source), `scheduled` (static/source).

**Policy/strategy:** ObservableInput; event; registration; callback; object entries; scheduled adaptation. **Parameterization:** source; event name; register/remove; selector; scheduler.

**Boundary:** Callback binding returns a factory, not an Observable; scheduled changes subscription/delivery; event removal does not imply aborting arbitrary producers.

#### F02 — Sequence generation

**Base responsibility:** Produce values from a specification rather than an external data source.

**Members:** `of` (static/source), `range` (static/source), `generate` (static/source).

**Policy/strategy:** explicit values; numeric progression; state transition. **Parameterization:** values; start/count; initial state; condition; iterate; selector; scheduler.

**Boundary:** A finite generator completes; an unbounded generator may not. Synchronous production must honor closure.

#### F03 — Clock sources

**Base responsibility:** Create occurrences driven by time or frame scheduling; release scheduled resources on disconnect.

**Members:** `timer` (static/source), `interval` (static/source), `animationFrames` (static/source).

**Policy/strategy:** one-shot; periodic; animation-frame. **Parameterization:** due time; period; scheduler; timestamp provider.

**Boundary:** Animation-frame values carry timing metadata; due times and periods differ.

#### F04 — Source selection and ownership

**Base responsibility:** Choose or build the source at subscription time.

**Members:** `defer` (static/source), `iif` (static/source), `using` (static/source).

**Policy/strategy:** factory; conditional; resource-scoped. **Parameterization:** factory; predicate; alternatives; resource factory.

**Boundary:** Using owns a resource and must dispose it; iif evaluates its predicate at subscription; defer does not imply sharing.

#### F05 — No-value sources

**Base responsibility:** Create a source that emits no next values, with an explicit lifecycle choice.

**Members:** `empty` (static/source), `EMPTY` (static/source), `never` (static/source), `NEVER` (static/source), `throwError` (static/source).

**Policy/strategy:** complete; remain silent; fail. **Parameterization:** scheduler (legacy); error factory.

**Boundary:** Completion, silence and failure are observably distinct; constants differ from factories. throwError is creation, not recovery.

#### F06 — Value projection

**Base responsibility:** For each accepted next, project one value without changing source order.

**Members:** `map` (pipeable), `mapTo` (pipeable), `pluck` (pipeable).

**Policy/strategy:** function; constant; property path. **Parameterization:** projector; constant; keys.

**Boundary:** User-function exceptions terminate; pluck can produce undefined; index is per subscription.

#### F07 — Value admission and routing

**Base responsibility:** Decide whether and to which output a next value belongs.

**Members:** `filter` (pipeable), `ignoreElements` (pipeable), `partition` (pipeable), `partition` (static/source).

**Policy/strategy:** predicate; suppress all; partition. **Parameterization:** predicate; type guard.

**Boundary:** Partition returns two Observables with separate subscriptions by default; ignoreElements still propagates lifecycle notifications.

#### F08 — Retention

**Base responsibility:** Retain an ordered selection, possibly ending upstream consumption early.

**Members:** `take` (pipeable), `takeLast` (pipeable), `takeWhile` (pipeable), `takeUntil` (pipeable), `first` (pipeable), `last` (pipeable), `elementAt` (pipeable).

**Policy/strategy:** prefix; suffix; predicate boundary; signal boundary; position; first/last match. **Parameterization:** count; predicate; inclusive; notifier; default; index.

**Boundary:** Suffix waits for completion; first/last/elementAt can fail or default when no match; take(0) never connects.

#### F09 — Omission

**Base responsibility:** Omit a defined portion while preserving order of retained values.

**Members:** `skip` (pipeable), `skipLast` (pipeable), `skipWhile` (pipeable), `skipUntil` (pipeable).

**Policy/strategy:** prefix; suffix; predicate boundary; signal boundary. **Parameterization:** count; predicate; notifier.

**Boundary:** SkipWhile latches at first failure; skipLast delays output rather than waiting to emit all at completion.

#### F10 — Duplicate suppression

**Base responsibility:** Suppress values equivalent under a specified memory and comparison policy.

**Members:** `distinct` (pipeable), `distinctUntilChanged` (pipeable), `distinctUntilKeyChanged` (pipeable).

**Policy/strategy:** all seen; consecutive; keyed. **Parameterization:** key selector; comparator; flush source.

**Boundary:** All-seen memory can grow without bound; consecutive memory is bounded; flush affects only distinct.

#### F11 — Sequence queries

**Base responsibility:** Answer or assert a property of the sequence, possibly with early termination.

**Members:** `every` (pipeable), `find` (pipeable), `findIndex` (pipeable), `isEmpty` (pipeable), `single` (pipeable), `sequenceEqual` (pipeable).

**Policy/strategy:** universal; existence; first match; position; uniqueness assertion; equality. **Parameterization:** predicate; comparator; second source.

**Boundary:** Find emits value or undefined, single asserts uniqueness and errors, sequenceEqual coordinates two sources. A broad query family, not one proven engine.

#### F12 — Accumulation

**Base responsibility:** Remember state across next values and expose accumulated information at a chosen boundary.

**Members:** `scan` (pipeable), `reduce` (pipeable), `count` (pipeable), `min` (pipeable), `max` (pipeable), `toArray` (pipeable).

**Policy/strategy:** incremental fold; final fold; count; extrema; collect. **Parameterization:** accumulator; seed; predicate; comparator; collection state.

**Boundary:** Scan emits incrementally; reduce/toArray depend on complete; empty seeded and unseeded reductions differ.

#### F13 — Asynchronous accumulation

**Base responsibility:** Update accumulated state through branch computations.

**Members:** `mergeScan` (pipeable), `switchScan` (pipeable).

**Policy/strategy:** overlap; latest. **Parameterization:** accumulator returning ObservableInput; seed; concurrency.

**Boundary:** Concurrent branches may see older state; switch cancels prior branch. Not just synchronous scan with a Promise.

#### F14 — Batch segmentation

**Base responsibility:** Collect values according to boundaries and emit materialized groups.

**Members:** `buffer` (pipeable), `bufferCount` (pipeable), `bufferTime` (pipeable), `bufferToggle` (pipeable), `bufferWhen` (pipeable), `pairwise` (pipeable).

**Policy/strategy:** signal; count; time; toggle; repeated closing; adjacent pair. **Parameterization:** boundary source; size/stride; span; scheduler; opening and closing functions.

**Boundary:** Pairwise emits full adjacent pairs only; bufferCount can flush incomplete final arrays; concurrent groups overlap.

#### F15 — Live segmentation

**Base responsibility:** Publish live segment Observables as their boundaries open and close.

**Members:** `window` (pipeable), `windowCount` (pipeable), `windowTime` (pipeable), `windowToggle` (pipeable), `windowWhen` (pipeable).

**Policy/strategy:** signal; count; time; toggle; repeated closing. **Parameterization:** boundary source; size/stride; span; scheduler; opening and closing functions.

**Boundary:** Window consumers must connect in time to receive values; live chunks are not delayed arrays.

#### F16 — Keyed segmentation

**Base responsibility:** Route values into live keyed groups with group-specific lifetimes.

**Members:** `groupBy` (pipeable).

**Policy/strategy:** keyed grouping; duration; connector. **Parameterization:** key selector; element selector; duration; connector.

**Boundary:** Group lifetime and source lifetime interact; group subjects normally do not replay.

#### F17 — Higher-order flattening

**Base responsibility:** Subscribe to branch computations and forward their next values according to an admission and cancellation policy.

**Members:** `mergeAll` (pipeable), `mergeMap` (pipeable), `mergeMapTo` (pipeable), `flatMap` (pipeable), `concatAll` (pipeable), `concatMap` (pipeable), `concatMapTo` (pipeable), `switchAll` (pipeable), `switchMap` (pipeable), `switchMapTo` (pipeable), `exhaust` (pipeable), `exhaustAll` (pipeable), `exhaustMap` (pipeable).

**Policy/strategy:** overlap; queue; latest; ignore while busy. **Parameterization:** projector or branch source; concurrency.

**Boundary:** All accepts branch descriptions; Map creates them. Outer completion may await active/queued branches; switching cancels.

#### F18 — Recursive expansion

**Base responsibility:** Feed each emitted value back into a branch-generating computation.

**Members:** `expand` (pipeable).

**Policy/strategy:** recursive feedback; bounded concurrency. **Parameterization:** projector; concurrency; legacy scheduler.

**Boundary:** Unlike flattening, branch outputs can generate further branches; recursion must stop or be cancelled.

#### F19 — Value coordination

**Base responsibility:** Coordinate multiple sources to produce results from their values.

**Members:** `combineAll` (pipeable), `combineLatestAll` (pipeable), `combineLatest` (pipeable), `combineLatestWith` (pipeable), `withLatestFrom` (pipeable), `zip` (pipeable), `zipAll` (pipeable), `zipWith` (pipeable), `combineLatest` (static/source), `zip` (static/source), `forkJoin` (static/source).

**Policy/strategy:** latest; primary-triggered latest; aligned pairs; final values. **Parameterization:** source collection; output projection.

**Boundary:** Zip queues, latest remembers, forkJoin waits for completion; higher-order All waits for outer completion before connecting.

#### F20 — Source forwarding

**Base responsibility:** Forward values without requiring a tuple of coordinated values; govern source activation and ownership.

**Members:** `merge` (pipeable), `mergeWith` (pipeable), `concat` (pipeable), `concatWith` (pipeable), `race` (pipeable), `raceWith` (pipeable), `merge` (static/source), `concat` (static/source), `race` (static/source).

**Policy/strategy:** overlap; sequential; first notification wins. **Parameterization:** sources; concurrency; legacy scheduler.

**Boundary:** Static versus pipeable input topology; race selects on notification and cancels losers; concat waits for completion.

#### F21 — Error recovery

**Base responsibility:** Replace a failed computation or advance through alternatives according to a terminal policy.

**Members:** `catchError` (pipeable), `onErrorResumeNext` (pipeable), `onErrorResumeNextWith` (pipeable), `onErrorResumeNext` (static/source).

**Policy/strategy:** switch on error; continue after either terminal kind. **Parameterization:** selector; caught source; alternative sources.

**Boundary:** Throwing an error is F05; onErrorResumeNext also advances on ordinary completion, and swallows source errors.

#### F22 — Fallback and empty assertion

**Base responsibility:** Choose a substitute outcome when the source completes without next values.

**Members:** `defaultIfEmpty` (pipeable), `throwIfEmpty` (pipeable).

**Policy/strategy:** default value; error on empty. **Parameterization:** default value; error factory.

**Boundary:** A source error is not empty completion; custom defaultIf extends this family beyond the native case.

#### F23 — Error reactivation

**Base responsibility:** Resubscribe to the source when it fails, according to a retry policy.

**Members:** `retry` (pipeable), `retryWhen` (pipeable).

**Policy/strategy:** count; configured delay; notifier. **Parameterization:** count; delay; resetOnSuccess; control selector.

**Boundary:** Retry count excludes initial attempt; notifier completion can complete the result; normal source completion is not retried.

#### F24 — Completion reactivation

**Base responsibility:** Resubscribe to the source when it completes, according to a repeat policy.

**Members:** `repeat` (pipeable), `repeatWhen` (pipeable).

**Policy/strategy:** count; configured delay; notifier. **Parameterization:** count; delay; control selector.

**Boundary:** Repeat count includes initial execution; errors normally pass through; retry and repeat share reactivation infrastructure, not trigger kind.

#### F25 — Emission gates

**Base responsibility:** Select emissions in response to a timing or control policy while preserving value identity.

**Members:** `audit` (pipeable), `auditTime` (pipeable), `debounce` (pipeable), `debounceTime` (pipeable), `sample` (pipeable), `sampleTime` (pipeable), `throttle` (pipeable), `throttleTime` (pipeable).

**Policy/strategy:** trailing window (audit); quiet period (debounce); sampling; leading/trailing throttle. **Parameterization:** control source or duration selector; period; scheduler; leading/trailing choices.

**Boundary:** Debounce resets on each value; audit does not; sample uses independent ticks; throttle can emit leading values. Four distinct policy subfamilies, not interchangeable.

#### F26 — Delivery delay

**Base responsibility:** Hold values until their release conditions are met.

**Members:** `delay` (pipeable), `delayWhen` (pipeable).

**Policy/strategy:** fixed duration or date; per-value duration. **Parameterization:** due; scheduler; duration selector; legacy subscription delay.

**Boundary:** DelayWhen in 7.8.2 releases on duration next, not bare complete; separate value delays can reorder output.

#### F27 — Time observation

**Base responsibility:** Annotate values with observed clock information without deliberately delaying them.

**Members:** `timestamp` (pipeable), `timeInterval` (pipeable).

**Policy/strategy:** timestamp; elapsed interval. **Parameterization:** timestamp provider; scheduler.

**Boundary:** Timestamp is absolute provider time; interval is elapsed time since subscription/previous next.

#### F28 — Deadline enforcement

**Base responsibility:** Enforce a maximum wait and terminate or replace overdue computation.

**Members:** `timeout` (pipeable), `timeoutWith` (pipeable).

**Policy/strategy:** first deadline; each deadline; fail; switch. **Parameterization:** first/each duration; date; scheduler; fallback.

**Boundary:** Timeout is not just an annotation; fallback changes output type and upstream cancellation.

#### F29 — Explicit and scoped distribution

**Base responsibility:** Distribute one source execution through an explicitly owned connection or selector scope.

**Members:** `publish` (pipeable), `publishBehavior` (pipeable), `publishLast` (pipeable), `publishReplay` (pipeable), `multicast` (pipeable), `connect` (pipeable), `connectable` (static/source).

**Policy/strategy:** manual connection; selector-scoped connection; subject strategy. **Parameterization:** connector; seed; replay size/window; selector.

**Boundary:** Connectable exposes a connect handle; connect(selector) returns an ordinary Observable. Scope and connector reset behavior need separate contracts.

#### F30 — Subscription-driven distribution

**Base responsibility:** Coordinate shared source execution and its lifetime with subscriber participation.

**Members:** `share` (pipeable), `shareReplay` (pipeable), `refCount` (pipeable).

**Policy/strategy:** live; replay; reference-counted ownership. **Parameterization:** connector; reset policies; replay size/window; scheduler; refCount.

**Boundary:** RefCount operates on a connectable; shareReplay need not disconnect at zero subscribers. Replay and reset decisions matter.

#### F31 — Boundary insertion

**Base responsibility:** Insert specified values at a sequence boundary.

**Members:** `startWith` (pipeable), `endWith` (pipeable).

**Policy/strategy:** prefix; suffix. **Parameterization:** values; legacy scheduler.

**Boundary:** EndWith only after normal completion; StartWith may emit before connecting upstream.

#### F32 — Observation and teardown effects

**Base responsibility:** Execute user effects without intentionally transforming forwarded data values.

**Members:** `tap` (pipeable), `finalize` (pipeable).

**Policy/strategy:** notification observation; teardown. **Parameterization:** callbacks; lifecycle hooks.

**Boundary:** Tap exceptions can error; finalize runs on completion, failure or unsubscribe, not merely on complete.

#### F33 — Protocol representation

**Base responsibility:** Translate between notification protocol and ordinary data values.

**Members:** `materialize` (pipeable), `dematerialize` (pipeable).

**Policy/strategy:** encode; decode. **Parameterization:** notification values.

**Boundary:** Materialized error is a next value followed by completion; dematerialize can terminate early.

#### F34 — Execution scheduling

**Base responsibility:** Choose where/when a subscription or notification is scheduled without specifying application values.

**Members:** `subscribeOn` (pipeable), `observeOn` (pipeable).

**Policy/strategy:** activation; notification delivery. **Parameterization:** scheduler; delay.

**Boundary:** SubscribeOn delays activation; observeOn schedules delivery; cancellation may prevent either from happening.


### Why not simply preserve every existing family name?

| Relationship | Design decision and rationale |
| --- | --- |
| Take / Skip | Keep separate interfaces for retain and omit; they share boundary logic but have different completion and cancellation obligations. |
| Retry / Repeat | Keep sibling families; error versus completion changes terminal semantics and even the meaning of count. Investigate a common reactivation engine beneath them. |
| Buffer / Window / Group | Share boundary concepts, not a single return type or subscription model. Batches are arrays, windows and groups are live branch Observables. |
| Debounce / Audit / Sample / Throttle | One candidate emission-gate family with four distinct strategies and fixed/dynamic control variants. Keep readable convenience names if needed; do not count those as separate fundamental responsibilities. |
| Scan / Reduce / MergeScan / SwitchScan | Synchronous state fold belongs to aggregateD; branch-valued state transitions belong to scanD. The latter has concurrency and cancellation contracts. |
| DefaultIfEmpty / Quantify | Detecting an empty sequence can support a query, but substituting or failing on emptiness is a fallback decision. Preserve defaultIf separately. |
| ThrowError / CatchError | Create a failing source versus recover a running computation. They share error vocabulary, not necessarily a single operator role. |
| Timestamp / Timeout | Reading time differs from enforcing a deadline. Timeout can cancel and replace an overdue source; timeoutWith belongs here with error recovery as a secondary relationship. |
| Publish / Share / Connect | Distinguish explicit/scoped connections from subscription-driven ownership, including resets and replay. |
| Flatten / Forward / Combine / Expand | Branch admission/cancellation, forwarding existing sources, combining multiple values, and recursive feedback have different topologies. |

A coarser map would group retry and repeat into reactivation, take and skip into selection boundaries, and buffer and window into segmentation. A finer map would separate the four gate policies, sequence equality from unary queries, and scoped connection from manual publishing. Neither alternative is ruled out. 34 is a useful first stable-core **candidate**, with 29 directly relevant to pipeable operator names; it is not an irreducible basis.

### Extension contract design sketch

Rather than accepting arbitrary unrelated operators as custom policies, constrain each extension to its family's responsibility. For example, a retention policy could make a decision on a received next:

```ts
type RetainDecision =
  | 'emit-and-continue'
  | 'drop-and-continue'
  | 'emit-and-complete'
  | 'drop-and-complete'

type NextPolicy<T, S> =
  (state: S, value: T, index: number) =>
    { state: S; decision: RetainDecision }
```

This is a **partial design sketch**, not a replacement for takeD. It can express next-driven prefix decisions but cannot by itself implement suffix retention or asynchronous notifier events; a full policy contract must represent those events, buffering/flush decisions and state initialized per subscription. Keep lifecycle, teardown and sharing responsibility in the engine. No runtime registry or mutation of the core is necessary for a user to supply a conforming policy. Verify all extensions independently before declaring the family stable.

## 3. Verification — independent evidence

Run:

```bash
npm ci
npm test
node research/inventory.mjs
# Deliberate taxonomy changes require regeneration:
node research/inventory.mjs --write
```

[family-discovery.test.mjs](../tests/family-discovery.test.mjs) contains 38 new tests:

- 1 complete public inventory audit, including exact alias verification, coverage, version and qualified names.
- 34 independently expected native-behavior witnesses (one per family), including virtual-time traces and subscription checks.
- 1 check that every candidate family has a behavioral witness.
- 1 generated finite-history test: 121 sequences of lengths zero to four over values 0, 1 and 2. It checks map composition, distinct idempotence, materialize/dematerialize round trips on completing value sequences, the relationship of seeded scan to reduce, and for three positive sizes the take/skip partition and buffer conservation properties.
- 1 counterexample test: take versus first on empty input, find versus single and pairwise versus bufferCount on a singleton.

All 69 repository tests passed with strict TypeScript compilation (31 existing tests + 38 new). The generated histories are an exhaustive finite domain, not a general mathematical proof or a random property-based testing campaign.

Representative witnesses cover native RxJS behavior, not unimplemented generalized APIs. The inventory establishes complete classification, not complete behavioral equivalence for every overload or operator. In particular, user-defined extension contracts and cross-family compositional laws need further tests. Time-sensitive experiments use TestScheduler virtual time; state and ownership experiments use explicit connection/cancellation observations.

### Next research steps

1. Review F01–F34 with particular attention to the broad query, selection, timing and distribution families.
2. Establish formal per-family contracts using Intuition → Specification → Verification within the broader discovery methodology.
3. Build and verify parameterized redesigns incrementally, starting with families with strong common contracts (retry, repeat, buffer, window, distinct and gate timing).
4. Add type-inference, error, reentrancy, unsubscription and sharing tests for all variants, using generated and model-based histories.
5. Evaluate whether the candidate count can be reduced while maintaining responsibility, semantic precision and API usability. Freeze core responsibilities only after evidence supports them.

**The structure is discovered. Its representation is designed. Its correctness is verified.**
