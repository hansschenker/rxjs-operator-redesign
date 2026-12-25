# RD-06 — Family, Strategy, Parameter and Invariants

*Hans Schenker and ChatGPT (OpenAI) · 25 December 2026 · RxJS 7.8.2*

What does **three** mean? On the sequence `2, 3, 7, 1`, `takeD('count', 3)` sends 2, 3 and 7 and completes at 7. With the same number, `takeD('last', 3)` waits for successful completion and sends 3, 7 and 1. If the source fails after 7, the Count observer has received all three values and completed. The Last observer receives only the error.

## Essential Statement

> **A family names the decision. A strategy says how to make it. A parameter supplies the rule or limit. An invariant tells us what must remain true when the inputs change.**

**Read the type before running the example.** The parameter type tells us what information the operator needs. The tuple tag tells us how it uses that information. Together they tell us which event to watch.

| Policy for Take | What the parameter supplies | Which event can settle the decision? |
| --- | --- | --- |
| `['count', 3]` | A number, measured in arrivals | The third value settles the prefix. |
| `['last', 3]` | A number, measured in retained values | Completion fixes the suffix. No arrival alone can prove it is the last. |
| `['while', belowFive]` | A predicate of value and index | The first failed test ends the prefix. An optional boolean decides whether to include the failure. |
| `['until', stop$]` | A separate control source | Its first `next` ends the prefix, even if its payload is `false`. |

The [RD-05 dispatchers](../docs/IMPLEMENTATION-GUIDE.md) already implement 34 candidate families. RD-06 checks 12 of them against independent models. The [smaller interfaces](../tests/rd-06/proposal.ts) live under `tests/`. They illustrate how to make a policy explicit and leave [the public API](../src/index.ts) unchanged.

[Run the checks](#run-the-checks) · [Compare all 12 families](#twelve-families) · [Explore Batches and Chunks](rd-06-batches.html) · [Replay a counterexample](#a-counterexample-in-one-value)

## Start with Take and Skip

Give `takeD` and `skipD` the readings **2, 3, 7, 1** and the same `while` predicate, `x => x < 5`. Take forwards 2 and 3, then closes on 7. Skip starts with 7 and keeps 1. Why does 1 get through? The first failure ends the decision. From then on, Skip never calls the predicate again.

In the [original Take and Skip implementation](../src/take-skip/index.ts), the first tuple element selects a strategy. The rest supplies its parameters. Together they form one policy. For `takeD('while', isText, true)`, Take is the family, `while` is the strategy, `isText` supplies the domain rule and `true` admits the first failure. The parameter changes which output type we can promise.

| Strategy | Take | Skip |
| --- | --- | --- |
| [Count](../tests/take-skip.test.mjs#L9-L21) | Forward at most the first `n`. Reaching `n` completes the result. Zero can prevent a source connection. | Drop the first `n` and forward the rest. Zero passes everything. |
| [Last](../tests/take-skip.test.mjs#L10-L21) | For positive `n`, retain a suffix until successful completion. Error or cancellation discards it. | Hold a lag of `n`. Each later arrival releases the oldest value. Discard the remaining suffix. |
| [While](../tests/take-skip.test.mjs#L12-L21) | Stop at the first failure. Optionally forward it before completing. | Forward that failure and everything after it. Never test again. |
| [Until](../tests/take-skip.test.mjs#L22-L46) | The first control value completes the output. A synchronous signal can prevent activation. | The first control value opens the gate and releases the control connection. |

**The reconstruction property.** Use two independent reads of the same finite, normally completing sequence `X`. For integer `n ≥ 0`, joining the values of Take Count and Skip Count reconstructs `X`. For Last, join Skip before Take. For a pure While predicate, join exclusive Take before Skip. Inclusive Take duplicates the first failing value if there is one. These are equalities of value lists. They say nothing about the time or cost of two live subscriptions.

### The TypeScript pattern

The type of each tuple position is part of the specification. A number cannot stand in for a predicate and Skip has no inclusive option. `Op<T>` preserves the value type. `Op<T, R>` describes an output type `R`. A type guard earns the narrower output only if every forwarded value satisfies it.

```ts
import * as rx from 'rxjs'

// -- Common
type Op<T, R = T> = rx.OperatorFunction<T, R>
type Signal = rx.ObservableInput<unknown>
type Predicate<T> = (value: T, index: number) => boolean

// -- TakeSkip
type SkipPolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>]
  | ['until', Signal]

type TakePolicy<T> =
  | ['count' | 'last', number]
  | ['while', Predicate<T>, inclusive?: boolean]
  | ['until', Signal]

export function takeD<T, S extends T>(
  kind: 'while', test: (x: T, i: number) => x is S, inclusive?: false
): Op<T, S>
export function takeD<T>(...p: TakePolicy<T>): Op<T>
export function takeD<T>(...p: TakePolicy<T>): Op<T> {
  switch (p[0]) {
    case 'count': return rx.take(p[1])
    case 'last': return rx.takeLast(p[1])
    case 'while': return rx.takeWhile(p[1], p[2])
    case 'until': return rx.takeUntil(p[1])
  }
}

export function skipD<T>(kind: 'while', test: Predicate<T>): Op<T>
export function skipD<T>(...p: SkipPolicy<T>): Op<T>
export function skipD<T>(...p: SkipPolicy<T>): Op<T> {
  switch (p[0]) {
    case 'count': return rx.skip(p[1])
    case 'last': return rx.skipLast(p[1])
    case 'while': return rx.skipWhile(p[1])
    case 'until': return rx.skipUntil(p[1])
  }
}
```

### Read the policy type as a question

Hans Schenker suggested reading the parameter types as a guide to behavior. Cover the implementation and ask which decision each type puts in the caller’s hands.

| Type in the policy | Question for the reader | Example |
| --- | --- | --- |
| `number` | What does one unit count? | Three arrivals, three retained values, three retries or three milliseconds |
| `Predicate<T>` | Which arrival makes a condition fail? | `takeD('while', x => x < 5)` |
| `Signal` | Which separate source supplies the controlling event? | `takeD('until', stop$)` |
| `Compare<T>` | Which two values are compared? | `distinctD('consecutive', same)` compares the last output with the new input. |
| `Fold<T, A>` and a seed | What state survives to the next arrival? | `aggregateD('scan', sum, 0)` |
| `Project<T, O>` with `O` an Observable input | Which Branch does the domain function describe? | `flattenD('switch', lookup)` |
| `SchedulerLike` | Whose clock determines when the deadline is due? | `gateD('audit', 'time', 5, clock)` |
| `Replay` | How much history is available and who closes unfinished work? | `shareD('replay', { bufferSize: 1, refCount: true })` |

A function in a parameter position can also be a value. Compare `mapD('constant', reset)`, which forwards the function itself, with `mapD('project', reset)`, which calls it. The tag tells us which role the function plays.

**The type boundary.** For `['A', 'B', 7, 'C']` and a string guard, exclusive Take returns `['A', 'B']` as strings. Inclusive Take can also emit `7`. Skip emits `[7, 'C']`, so narrowing it to numbers would be unsound. Only exclusive Take earns `Op<T, S>`. The linked [Take and Skip type tests](../src/take-skip/types.ts) illustrate exclusive and inclusive Take. The [native predicate overloads](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeWhile.ts) explain the distinction.

**When does the choice take effect?** The D stands for Dynamic in this project. Calling `takeD` selects a native operator while describing the workflow. Connecting starts this consumer’s participation. A live button may already exist. A control `next(false)` still acts. Silent notifier completion leaves either gate unchanged. A notifier error reaches an active result. Changing a variable that held the tuple cannot reconfigure a running connection.

### What TypeScript can infer

Start with `numbers: Observable<0 | 1>` and infer the result without an output annotation. In TypeScript 5.8.3 and 5.9.3 the unannotated Boolean call loses more information than a comparison of runtime values would reveal.

| Expression inside `numbers.pipe(…)` | Inferred value type | Reason |
| --- | --- | --- |
| `rx.takeWhile(Boolean)` | `1` | RxJS supplies a specific truthiness overload. |
| `takeD('while', Boolean)` | `unknown` | Both experimental APIs lack the Boolean constructor overload. |
| `takeD<0 \| 1>('while', Boolean)` | `0 \| 1` | Supplying the input type preserves it. |
| `takeD('while', isOne)` | `1` | The guard `(x: 0 \| 1): x is 1 => x === 1` narrows the output. |

The [strict type checks](../tests/rd-06/types.ts) verify 21 inferred results and 14 calls or assignments that must fail. A test that only rejects assignment to `Observable<1>` would miss the difference between the union and `unknown`.

## Twelve families

Choose a family by the decision the workflow needs. The first link in each row opens the typed proposal. The second shows usage with the repository’s operators. The third opens the generated check. Family IDs follow the [RD-04 inventory](RD-04-FUNDAMENTAL-FAMILIES.md).

| Family and types | Decision | Usage | Invariant |
| --- | --- | --- |
| [F08 · Take](../tests/rd-06/proposal.ts#L10-L32) | Which values finish a selection? | [Examples](../tests/take-skip.test.mjs#L9-L27) | [Property](../tests/rd-06/contracts.test.ts#L55-L73) |
| [F09 · Skip](../tests/rd-06/proposal.ts#L10-L43) | Which values precede admission? | [Examples](../tests/take-skip.test.mjs#L14-L53) | [Property](../tests/rd-06/contracts.test.ts#L55-L73) |
| [F06 · Map](../tests/rd-06/proposal.ts#L45-L55) | What does each arrival become? | [Examples](../tests/generalized-families.test.mjs#L56-L61) | [Property](../tests/rd-06/contracts.test.ts#L75-L81) |
| [F10 · Distinct](../tests/rd-06/proposal.ts#L57-L70) | Which history defines a duplicate? | [Examples](../tests/generalized-families.test.mjs#L86-L93) | [Property](../tests/rd-06/contracts.test.ts#L82-L91) |
| [F12 · Aggregate](../tests/rd-06/proposal.ts#L72-L88) | Who sees intermediate states? | [Examples](../tests/generalized-families.test.mjs#L103-L114) | [Property](../tests/rd-06/contracts.test.ts#L92-L98) |
| [F14 · Buffer](../tests/rd-06/proposal.ts#L90-L105) | When is a Batch ready? | [Examples](../tests/generalized-families.test.mjs#L126-L140) | [Property](../tests/rd-06/contracts.test.ts#L99-L132) |
| [F15 · Window](../tests/rd-06/proposal.ts#L90-L111) | When can a Chunk be observed? | [Examples](../tests/generalized-families.test.mjs#L141-L151) | [Property](../tests/rd-06/contracts.test.ts#L99-L132) |
| [F17 · Flatten](../tests/rd-06/proposal.ts#L113-L133) | Which Branch may run? | [Examples](../tests/generalized-families.test.mjs#L157-L167) | [Property](../tests/rd-06/contracts.test.ts#L134-L177) |
| [F23 · Retry](../tests/rd-06/proposal.ts#L155-L165) | What permits another attempt? | [Examples](../tests/generalized-families.test.mjs#L199-L204) | [Property](../tests/rd-06/contracts.test.ts#L178-L202) |
| [F24 · Repeat](../tests/rd-06/proposal.ts#L155-L171) | How many passes may start? | [Examples](../tests/generalized-families.test.mjs#L205-L209) | [Property](../tests/rd-06/contracts.test.ts#L178-L202) |
| [F25 · Gate](../tests/rd-06/proposal.ts#L135-L153) | Which event releases a reading? | [Examples](../tests/generalized-families.test.mjs#L210-L225) | [Property](../tests/rd-06/contracts.test.ts#L204-L232) |
| [F30 · Share](../tests/rd-06/proposal.ts#L173-L181) | Who owns the connection? | [Examples](../tests/generalized-families.test.mjs#L261-L269) | [Property](../tests/rd-06/contracts.test.ts#L233-L265) |

**How to read the invariants.** Unless a case says otherwise, each connection has private state, inputs are serialized, functions are pure, and finite input ends normally. Counts are nonnegative integers. Group sizes, strides, finite concurrency limits, periods and replay sizes are positive integers. TypeScript’s `number` cannot enforce these constraints. Validate external settings before constructing a tuple. Timed tests use the RxJS TestScheduler with one millisecond per frame.

### F06 · Map each arrival

A display can use `mapD('project', (n, i) => i + '/' + n)` to label a sequence of numbers. A reset button can use `mapD('constant', resetAction)`. The second spelling distinguishes a function held as a value from a function to execute.

**Invariant.** For each input `xᵢ` at time `tᵢ`, deliver `f(xᵢ, i)` at `tᵢ`, with index starting at zero on each connection. Constant mode emits the same reference at every position. If the projection throws on item `j`, error at that item and release the source. The lab checks the sequence against array projection and the failure against [a timed trace](../tests/rd-06/contracts.test.ts#L378-L387).

### F10 · Remember keys or just the last decision

For `A, A, B, A`, `distinctD('all')` yields `A, B` and `distinctD('consecutive')` yields `A, B, A`. The first is useful for unique IDs in a session. The second lets a heading return to Right after a turn.

**Invariant.** All emits the first occurrence of each key since the last flush. Memory grows with unique keys. Consecutive compares against the last **emitted** value. With `same(a, b) = abs(a − b) < 2`, the input `0, 1, 2` emits `0, 2`. Comparing to the last input would lose 2. The defaults also differ for `NaN, NaN`. The [Set in distinct](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinct.ts) keeps one. [Strict equality](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilChanged.ts) admits both.

### F12 · Decide when to publish a total

For `2, 3` with seed zero, `aggregateD('scan', sum, 0)` sends 2 and 5. `aggregateD('reduce', sum, 0)` sends 5 once on completion. `aggregateD('array')` sends one array. All three retain state. Only the array collector must keep every original value in this example.

**Invariant.** Compare each Scan result with a fold of the corresponding prefix. Compare Reduce with one fold of the whole list. Empty input gives zero Scan emissions, one seed from Reduce and one empty array from the array collector. Failure and cancellation discard the unpublished answer. The lab requires an explicit seed, including when `undefined` itself is intentional.

**Move Finish across the fold.** In the [packing station experiment](../tests/rd-06/contracts.test.ts#L328-L338), 2 arrives at 10 ms and 3 at 20 ms. Finish emits `false` at 25 ms. Put `takeD('until', finish$)` before Reduce and the accumulator receives completion, publishes 5 and completes. Put it after Reduce and the display completes while the accumulator is cancelled. Both source connections end at 25 ms.

### F14 and F15 · A Batch closes, a Chunk opens

Give `bufferD('count', 2)` and `windowD('count', 2)` exactly four values. The first delivers two arrays. The second opens a third live sequence immediately after value 4. Completion ends that Chunk before it can carry any values. A consumer that counts groups sees **two versus three**.

**Try it.** Download [rd-06-batches.html](rd-06-batches.html) and open it locally. Change the input length from 4 to 5, then change the stride from 2 to 1 and to 3. Stride counts arrivals between starts. This model assumes immediate subscription to each Chunk and normal completion. The offline model covers 225 choices of input length, group size and stride. The executable property also checks when RxJS emits each Batch and opens each Chunk.

**Count invariant.** For input length `n`, size `k` and stride `d`, each group beginning at zero-based offset `j` contains `xs.slice(j, j + k)`. [Buffer Count](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts) starts at `0, d, 2d, …` while `j < n`. [Window Count](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowCount.ts) opens while `j ≤ n`. That yields `ceil(n / d)` Batches and `1 + floor(n / d)` Chunks. An empty final Chunk appears exactly when `n` is a multiple of `d`, including zero.

**Boundary invariant.** With `d < k`, groups overlap. With `d > k`, gaps can omit readings. Only `d = k` guarantees that joining the count groups reconstructs every input. Count Batches send a short nonempty suffix on completion and discard it on error or cancellation. A signal can close an empty Batch. An already connected Chunk observer can have seen values before a failure. A late one can miss them.

**Output shape.** `bufferD('pairwise')` emits exactly `max(0, n − 1)` adjacent pairs. It skips the short tail that `bufferD('count', 2, 1)` would release. The tuple overload keeps both positions typed. To collect live Chunks immediately, follow `windowD('count', 2)` with `rx.mergeMap(w => w.pipe(rx.toArray()))`.

### F17 · Admit, queue, replace or ignore a Branch

Consider two searches. A starts at 0 ms, B arrives at 100 ms, and the request source completes at 150 ms. Each private Branch reports once and completes 250 ms after it starts. Predict B’s **subscription time** before looking at the results.

| Strategy | What happens at 100 ms? | Result and completion |
| --- | --- | --- |
| `merge` · allow overlap | Start B with A still active. | A at 250, B at 350. Complete at 350 ms. |
| `concat` · queue | Hold B until A completes at 250 ms. | A at 250, B at 500. Complete at 500 ms. |
| `switch` · only latest | Cancel A and start B. | B at 350. Complete at 350 ms. |
| `exhaust` · ignore while busy | Discard B without projecting it. | A at 250. Complete at 250 ms. |

**Invariants.** Merge admits at most its concurrency limit at once. With a limit of one, new work waits in arrival order. Concat preserves that queue. Switch cannot forward further messages from a replaced Branch. Exhaust never starts a competing Branch during a busy interval. A source completion stops new admissions. The result waits for admitted work and any queue to drain. A propagated error or downstream cancellation closes active connections and drops the queue. Whether a real request aborts depends on its teardown.

The table is a worked prediction. The generated test varies both durations and the second arrival, separates Branch emission from completion by one frame and avoids ties. It checks actual source and Branch connections as well as results. [A fixed three-request test](../tests/rd-06/contracts.test.ts#L488-L496) checks `flattenD('merge', request, 2)`. The projection can return an Observable, an array or another `rx.ObservableInput`. `ObservedValueOf` recovers the delivered value type.

### F23 and F24 · Count attempts or passes

`retryD('count', 2)` permits an initial attempt plus two retries. `repeatD('count', 2)` permits two passes in total. The deciding event is different. [Retry](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retry.ts) reacts to error and stops on success. [Repeat](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeat.ts) reacts to completion and propagates error.

**Retry invariant.** Make each subscription emit its attempt number, then fail. With budget `r`, expect `1…r+1`, one final error and `r+1` teardowns. With zero retries, the first attempt still runs. Values delivered before a retry stay delivered. A non-idempotent effect may happen twice.

**Repeat invariant.** For a repeatable finite source that completes successfully and count `p`, expect `p` copies of the values followed by one completion. Zero passes means zero source starts. [Cancel during a configured delay](../tests/rd-06/contracts.test.ts#L358-L365) and no later attempt or pass starts. The exact counts assume the consumer stays connected and each permitted delay releases the next attempt. A delay input can also complete without releasing it or fail.

**Proposal.** Require explicit counts and exclude `resetOnSuccess: true` in this subset. That option can renew the retry budget on each `next`. The overloads document both units. RxJS itself accepts a number or an options object, so the extra tag mainly helps a tool that stores the choice. A handwritten `retry(2)` is already concise.

### F25 · Which event releases the pending value?

A arrives at 1 ms, B at 3 ms and the source completes at 4 ms. The four time policies use 5 ms on the same scheduler, with subscription at 0 ms. The default throttle has a leading edge only.

| Call | Event that releases a value | Predicted notification history |
| --- | --- | --- |
| `gateD('debounce', 'time', 5)` | Silence since the latest arrival, or early completion | B and completion at 4 ms |
| `gateD('audit', 'time', 5)` | End of the interval opened by A | B and completion at 6 ms |
| `gateD('throttle', 'time', 5)` | First eligible arrival | A at 1 ms, completion at 4 ms |
| `gateD('sample', 'time', 5)` | Periodic tick while connected | Completion at 4 ms without a reading |

**Invariant for generated bursts.** Keep both arrivals and the source end before the first tick. Debounce flushes the last value on completion. Audit waits until the active interval ends. Throttle has already sent the first. Sample cannot emit without a tick. Replace completion with error or unsubscribe and none releases a pending value. Error reaches the observer. Unsubscribe ends participation silently.

**Dynamic control.** With `gateD('sample', 'signal', tick$)`, a tick releases at most one new reading. Two ticks with no intervening data cannot deliver the same arrival twice. Distinct arrivals may carry equal values. The clock comes from the scheduler or the control source. The tuple rejects a bare tick source as the duration selector for Debounce.

### F30 · Share the work and specify what a late reader gets

Connect A, emit 2, connect B, then emit 3. With `shareD('live')`, B sees 3. With `shareD('replay', { bufferSize: 1, refCount: true })`, B sees 2 immediately and then 3. Put the sharing boundary after Scan to share the running state. Put it before Scan to give each reader its own accumulator.

**Invariant.** While two observers overlap, count one source start. Removing A leaves B connected. With the defaults of Live or the replay setting above, removing the last reader before completion closes the source once. A later connection starts fresh. In [RxJS 7.8.2 replay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts), successful completion retains cached values and the terminal notification. Failure resets the cache for the next connection. With `refCount: false`, an unfinished source may remain connected at zero readers.

**A type gap reproduced in RD-05.** The [wider dispatcher](../src/families/distribution.ts) accepts `rx.NEVER.pipe(shareD('refCount'))` under strict TypeScript. Connecting produced `TypeError: source.connect is not a function`. That legacy policy needs a connectable input. A future design could require a connectable input in a separate signature. The proposed ordinary pipeable interface requires explicit replay size and ownership and exposes only Live and Replay.

## One control value, six decisions

The operator taxonomy distinguishes Data Messages, Control Signals and Lifecycle Signals by how the receiver uses them. Try this shared history. Send `2, 3`, then two consecutive `next(false)` signals, complete the control source, send `3, 7` and complete the data source. Each operator observes the same live inputs from the start.

| Receiver | What the signal does | Values observed |
| --- | --- | --- |
| Take Until | Completes the result on the first signal | `2, 3` |
| Skip Until | Opens the gate and releases the notifier | `3, 7` |
| Buffer Signal | Emits a Batch, including an empty one | `[2, 3], [], [3, 7]` |
| Window Signal | Closes one live Chunk and opens another | Three Chunks with the same contents when consumed immediately |
| Distinct All | Clears remembered keys | `2, 3, 3, 7` |
| Sample Signal | Releases the latest new reading | `3` only |

The value `false` has no special power here. Its arrival triggers six different decisions. [This property](../tests/rd-06/contracts.test.ts#L266-L297) generates both sides of the boundary, including an empty side. It can catch an implementation that tests truthiness, replays a sample or treats notifier completion as a second kind of boundary.

## From intention to a verified workflow

### When is a new name useful?

In the [counting example](../tests/rd-06/contracts.test.ts#L317-L327), numbers 1…8 arrive every 100 ms starting at 100 ms. `filter(isEven) → takeD('count', 3)` gives 2, 4, 6 and closes at 600 ms. Swapping the stages gives only 2 and closes at 300 ms. The lab asserts both connection histories.

The family makes the choice of boundary easy to inspect. The [Toolbox operator](https://github.com/hansschenker/rxjs-operator-toolbox/blob/e3c31a7812b6af47b09c6f6cc403c61c0915c6bc/src/custom-operators.ts) `takeEvenNumbers(3)` does something else for the caller. It fixes the order and tells us what three counts. Keep that name when the same decision recurs. For a single fixed native operation, `take(3)` is shorter. A family is most useful when a builder or learner needs to vary the decision.

### Snake controller · Keep the heading, never replay a move

Start facing Right. Up arrives at 20 ms, Left at 25 ms and a tick at 30 ms. Up takes the first legal slot. The tick commits Up and produces one move. A monitor joining just after the tick should receive Up as the current heading and no movement until another tick.

| Requirement | Decision in the plan | Independent observation |
| --- | --- | --- |
| First legal turn per tick | A seeded Scan keeps the current frame. The domain function `update` owns turn legality. | Partition the history at ticks. Use an allowed-turn table to choose the first legal direction in each interval. |
| Current heading, live moves | Seed the frame. Replay one shared frame. Deduplicate headings. Skip one frame per movement reader. | A late reader sees one current heading and only future moves. Two straight ticks produce two moves and no new heading. |
| End the session | Apply Take Until before sharing state. | Count one upstream action connection, its teardown and one completion per active observer. A later tick is silent. |

The [controller](../tests/rd-06/contracts.test.ts#L394-L418) receives decoded directions and tick actions. Overlapping observers share a single state machine. The Skip stage in each new movement connection receives a seed or a current frame first. Remove that guarantee and `skipD('count', 1)` can swallow a real move.

```ts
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
```

**Independent check.** The [reference model](../tests/rd-06/contracts.test.ts#L420-L471) derives expected behavior from the rule. The generator varies the join position and histories of up to 30 actions, starting with Right. Its reference function never calls `update`. `exhaustMap` would require a Branch lifetime. A pending turn is ordinary state, so the reducer is the simpler implementation.

## Run the checks

Use Node.js 22 or later in the repository root. The test build compiles the public library first. A second strict build checks the narrow proposal, its type expectations and the shared contracts. The test-only files stay outside the public entry point.

```bash
npm ci
npm run test:rd-06
npm test
```

The focused command runs **46 named checks**. [One suite](../tests/rd-06/contracts.test.ts) runs against the built RD-05 exports and the same suite runs against the experimental subset. Each run has **12 properties × 100 trials** with seed `20261225`, plus **11 fixed examples**. The two implementations see the same 1,200 generated inputs, including any repeats. Two properties check Take and Skip. Three more pair Buffer with Window, Retry with Repeat, and the controller with an independent model. Six check Map, Distinct, Aggregate, Flatten, Gate and Share individually. The last sends one control sequence to six receivers.

**Recorded run** · Node.js 24.24.0, TypeScript 5.8.3 in strict mode, RxJS 7.8.2 and fast-check 4.10.2. All 150 tests passed, comprising the 104 tests through RD-05 and 46 new checks. An additional run with seed `782` passed 500 trials per property on each implementation.

```bash
FC_SEED=782 FC_RUNS=500 npm run test:rd-06
```

**What counts as agreement?** For a given input and clock, record the frame, order and payload of each notification, the terminal kind or silent cancellation, and the start and end of each relevant source, control and Branch connection. Compare against native operators to catch dispatch mistakes. Compare against independent slices, folds, schedules and connection counts to catch a mistaken specification. Each property checks the observations relevant to its rule.

### How a property works

Generate arrays of up to 24 integers from −6 to 6. Find the boundary with `findIndex`. Then compare the output of each operator with an array slice. The [comparison helper](../tests/rd-06/contracts.test.ts#L32-L49) runs the described operator on two separate subscriptions and the corresponding native operator once. The last assertion checks which values actually reached the predicate.

```ts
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
```

### A counterexample in one value

What if Take always included the first failure? In a disposable copy, we replaced `rx.takeWhile(p[1], p[2])` with `rx.takeWhile(p[1], true)`. The first trial failed. Fast-check shrank it four times to **`[-1]`**. At index zero, −1 fails the predicate. Exclusive Take must emit nothing. The changed implementation emitted −1. The [fixed regression](../tests/rd-06/contracts.test.ts#L299-L316) preserves that distinction for Take, inclusive Take and Skip.

After building, replay that input with the recorded seed and path. Restrict path replay to the failing property because each generator has its own shrinking history. Both checked-in implementations pass this replay.

```bash
FC_SEED=20261225 FC_PATH=0:1:0:2:2 node --test \
  --test-name-pattern='stop testing at the first failure' dist/rd-06/contracts.test.js
```

## Findings and open questions

**Established for these cases.** The two interfaces agree with the tested contracts for values, ordering, timing and lifetime. The observed type differences for `Boolean` and the connectable requirement for `refCount` remain important even when ordinary value examples pass.

**Scope.** Timed tests use a virtual clock and avoid ambiguous ties. The generated Branch cases cover two competing requests. A separate example covers bounded concurrency. Same-frame races, reentrant producers, host timing, arbitrary delay inputs, every legacy overload and unbounded histories remain outside this evidence. A finite test suite cannot establish universal semantic equivalence.

**Keep the typed tuples for descriptions.** They reject misplaced parameters, but TypeScript overloads can reject a spread union of otherwise valid tuples if no public overload covers that union. Narrow a stored tuple by its tag before dispatch, or publish a tested union signature when its result type is unambiguous. A standalone factory with no source context may also need an explicit input type, such as `takeD<number>('count', 3)`.

**Keep the workflow readable.** Use a single strategy name when it fixes a recurring ordering or ownership decision. Keep separate output types for Batches and Chunks and separate budgets for Retry and Repeat. The current dispatchers use a closed set of tags. The project calls the longer-term goal [Stable Core, Open Behavior](../docs/DESIGN-PHILOSOPHY.md). Adding a new tag requires editing the dispatcher. Runtime policy changes, third-party extensions and the size of a minimal core remain research questions.

### Next review batch

1. **Selection.** Add a builder example that compares exclusive and inclusive Take with the same guard. Check the inferred type and the first failing value.
2. **Segmentation.** Bring the offline size and stride comparison into the Toolbox. Require the empty final Chunk to remain visible at exact boundaries.
3. **Distribution.** Separate legacy connection management from ordinary sharing. Require a rejected ordinary input at compile time and a verified connectable example before promotion.

> When a policy changes, which value arrives next, when does it arrive, and whose connection closes?
