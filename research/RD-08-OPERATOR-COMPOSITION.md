# RD-08 — Operator Composition

*Hans Schenker and ChatGPT (OpenAI) · 25 December 2026 · RxJS 7.8.2*

The player presses **Up**, then **Left**, before the snake moves. A reader changes the filter while **page 7** is loading. In both workflows, a second action arrives while the first decision is still open. Should the latest action win?

For Snake, we keep the **first legal turn** until the next tick. For the table, we accept a reply only from the **latest complete query**. These choices come from the two intentions. RxJS gives us the means to express them.

[Snake Game](#uc-01--snake-game) · [Dynamic Server-Side Pagination](#uc-02--dynamic-server-side-pagination) · [Dynamic counter](#companion-experiment--dynamic-counter) · [Verification](#verification) · [Essential Statements](#essential-statements)

## What can this operator observe?

Consider Time Handling (RA-06). Imagine a sensor sending an invalid reading every second. We want an alarm after five seconds of silence. Does an invalid reading break the silence?

| Workflow, in execution order | What restarts the deadline? | What the test observes |
| --- | --- | --- |
| `timeout(5000)` → `filter(isValid)` | Every reading | The source completes normally at 6 seconds. |
| `filter(isValid)` → `timeout(5000)` | Only a valid reading | A timeout error occurs at 5 seconds. |

Both consumers receive zero readings. Comparing just their values would miss the entire difference. The [virtual-time example](../tests/rd-08/composition.test.ts) checks the terminal event and its time using `timeoutD` and `filterD`.

**A method for studying composition**

1. **Intention.** Describe the result in the user's language.
2. **Responsibility.** Name the decision each operator owns.
3. **Order.** Move one operator and predict which events it can still see.
4. **Interaction.** Identify what survives between events, what starts work and who can stop it.
5. **Verification.** Compare values, time, completion, errors and connection lifetimes against the intention.

[RD-07](RD-07-RESPONSIBILITY-AREAS.md) supplies the five levels for a single decision. We propose adding **Reactive Intention** and **Reactive Workflow** above them. The table follows one critical decision through each workflow.

| Level | Snake | Server-side pagination |
| --- | --- | --- |
| Reactive Intention | Prevent a reversal between moves | Prevent an obsolete page from replacing the current one |
| Reactive Workflow | Merge keys and ticks → remember one turn → emit a move on each tick | Merge controls → build a complete query → switch requests → share the View |
| Responsibility Area | RA-02 · Value Processing | RA-04 · Coordination |
| Family | F12 · `aggregateD` | F17 · `flattenD` |
| Policy | `scan` | `switch` |
| Parameterization | Movement rule and initial head position | Function from query to request Branch |
| Invariant | Each active tick moves one cell without reversing the previous heading. | After a new query takes over, no result from the previous Branch reaches the View. |

## UC-01 — Snake Game

**Intention.** Give the player one legal turn per tick. A key changes the pending decision. Only a clock tick moves the head.

Start at `(0, 0)`, heading right. Increasing y means moving down. Read the following events in delivery order.

| Frame | Event | Pending turn after event | Committed heading | Output position |
| ---: | --- | --- | --- | --- |
| 1 | Up | Up | Right | — |
| 2 | Left | Up | Right | — |
| 4 | Tick | — | Up | `(0, -1)` |
| 6 | Left | Left | Up | — |
| 8 | Tick | — | Left | `(-1, -1)` |
| 10 | Stop | — | Left | Complete |

**Why latest alone fails.** Sampling the most recent raw key with `withLatestFrom` supplies Left at frame 4. Moving left would reverse the current heading. Rejecting Left at that point still loses the earlier Up. The workflow has to remember the accepted turn *before* the next tick.

**Chosen rule.** Ignore repeated and opposite directions. The first perpendicular key reserves the turn. Further keys before the tick are discarded. The tick commits the turn and clears the reservation. A game that queues two legal turns would need a different specification and a different test.

[The movement implementation](../tests/rd-08/snake.ts) tags the two inputs, then composes the following steps.

```ts
return merge(turns$, steps$).pipe(
  aggregateD('scan', update, initial),
  filterD('predicate', state => state.moved),
  mapD('project', state => state.head),
  takeD('until', stop$)
)
```

- **Why Scan comes first.** The reducer needs both turn requests and ticks. Filtering out turns before Scan would remove the information needed to steer.
- **Why Filter follows Scan.** A key can update memory without producing a move. The View sees exactly one new position per active tick.
- **Lifetime.** The caller supplies the clock. A Stop `next` completes the result and releases the key, clock and Stop connections. The state belongs to one subscription. Consumers that need the same game should share the resulting model.

The [generated test](../tests/rd-08/properties.test.ts) uses a separate rule. It looks at the whole group of keys between two ticks and finds the first direction perpendicular to the previous movement vector. It also checks intervals without keys and a final group interrupted by Stop. Board edges, food and collisions are outside this movement experiment.

## UC-02 — Dynamic Server-Side Pagination

**Intention.** Change page size, navigate forward or backward, jump to the first or last page, sort and filter. An accepted change should issue one request with a consistent configuration. A cancelled request must never overwrite the new View.

### Follow one filter change

The reader is waiting for page 7, with 10 rows per page and ascending order. They select the filter `pear`.

| Frame | Event | Request ownership | Visible View |
| ---: | --- | --- | --- |
| 0 | Subscribe | Start `all / 7 / 10 / asc` | Loading page 7 |
| 2 | Filter becomes `pear` | Release the old Branch and start `pear / 1 / 10 / asc` | Loading page 1 |
| 4 | The same filter is selected again and the new result arrives | No extra request | Page 1 of pears |
| 8 | The old producer sends a late result | Its connection closed at frame 2 | Page 1 of pears remains visible |
| 10 | Close the table | Unsubscribe from controls | Complete |

**Why a single action matters.** If independent controls publish `filter = pear` and then `page = 1`, `combineLatest` can expose `pear / 7` before `pear / 1`. Switching requests might cancel the intermediate request after it starts. A reducer can avoid issuing it altogether. Use `combineLatest` when each intermediate combination is meaningful.

The input to [`queries`](../tests/rd-08/pagination.ts) is a sequence of typed actions. For separate UI controls, merge their actions into one sequence. A filter change and its page reset belong to **one** action. The reducer returns the existing query object for a no-op, so consecutive identity comparison suppresses redundant work.

### The page controls

Pages start at 1. The server returns the filtered total before slicing out the requested rows. The last position is `max(1, ceil(total / pageSize))`. Zero results leave an empty page 1.

| Action | Decision | Example with 103 matching rows |
| --- | --- | --- |
| **First** | Go to page 1 | 4 → 1 |
| **Backward** | Subtract one, stopping at 1 | 5 → 4 |
| **Forward** | Add one, stopping at the last page | 1 → 2 |
| **Last** | Use the current filtered total and page size | With size 25, page 5 contains rows 101–103. |
| **Page size** | Accept a changed positive integer and reset to page 1 | Switching from 25 to 50 makes page 3 the new last page. |
| **Filter or sort** | Change the selected field and reset to page 1 in the same transition | Filtering to 51 even numbers at size 50 leaves two pages. |

Attempts to move past a boundary, duplicate settings and invalid size edits produce no additional work. Navigation uses the exact ready View that supplied the controls. A click from an obsolete View is ignored. If the total shrinks and the requested page no longer exists, Forward has no effect. Last lets the user explicitly request the new boundary. We avoid an automatic second request.

### How the steps cooperate

| Step | Responsibility and ordering |
| --- | --- |
| `aggregateD('scan', update, seed)` → `startWith(seed)` | Apply each action to one immutable query. Issue the initial query upon subscription. |
| `distinctD('consecutive')` | Eliminate no-ops before the request factory runs. |
| `scheduleD('activate', queueScheduler)` → `scheduleD('deliver', queueScheduler)` | Connect the action input before delivering the seed. Even an immediate Forward action from a synchronous first reply reaches the reducer. |
| `flattenD('switch', load)` | Keep the latest query. Disconnect the previous request Branch before connecting the new one. |
| `errorD('catch', …)` **inside** `load` | Turn a request failure into a failure View for that query. The next changed action still works. |
| `takeD('until', stop$)` **after** Flatten | Closing the table cancels a request already in flight. Placing Stop before Flatten can let that request finish. |
| `shareD('replay', { bufferSize: 1, refCount: true })` | The table and navigation controls share one execution. The final disconnect releases unfinished work. |

The [complete TypeScript example](../tests/rd-08/pagination.ts) accepts a request function returning one page or an error. The caller can supply a live server adapter or the [in-memory server used in the tests](../tests/rd-08/composition.test.ts). The server contract is `{ rows, total }`. The View distinguishes loading, ready and failure, each tagged with its query.

```ts
return queries(actions$, initial).pipe(
  flattenD('switch', load),
  takeD('until', stop$),
  shareD('replay', { bufferSize: 1, refCount: true })
)
```

**What cancellation guarantees.** The old reply cannot reach the consumer through the closed subscription. Aborting a transport requires a corresponding teardown in the adapter. A server may still finish work it has already received. The late-reply test deliberately uses a producer that keeps running.

## Companion experiment — Dynamic counter

**Which changes should restart a clock?** [BioPhoton’s workshop](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis/blob/480925e55aa34a4d97242d53cecbae5c9a3da0a7/readme.md) gives us a way to explore that question without a server. Its [counter implementation](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis/blob/480925e55aa34a4d97242d53cecbae5c9a3da0a7/index.ts#L49-L111) merges commands, remembers state with Scan, switches a timer when running status or speed changes, and reads direction and step at tick time. The [original package](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis/blob/480925e55aa34a4d97242d53cecbae5c9a3da0a7/package.json) specifies RxJS `^6.3.3`.

The counter reveals a distinction that also matters in the two workflows above. Snake remembers a new direction without moving. The counter remembers a new step without rescheduling. Pagination, on the other hand, replaces work when its query changes.

### Try it

Run `npm run example:rd-08` after installing the dependencies. Open **`dist/rd-08/counter.html`** in a browser. The [builder](../tests/rd-08/build-counter.mjs) combines the [interface template](rd-08-counter.html), the [tested TypeScript module](../tests/rd-08/counter.ts) and the locally installed RxJS 7.8.2 bundle into one offline file.

1. Start with a one-second period. Change direction to Down and set the step to 3. The next scheduled tick subtracts 3.
2. Set the count to 20. The display changes immediately. The clock retains its schedule.
3. Change the period to two seconds. The next tick waits two full seconds. Compare the event times in the log.
4. Pause, resume and reset. Pause preserves the count and settings. Reset restores the initial paused model.

### Read the counter workflow

`createCounter` takes two event sources. User actions change the Model. A Stop signal ends the workflow and releases its clock. Pause leaves the controls connected so Start can resume counting.

```ts
import { Subject } from 'rxjs'
import { createCounter, type CounterAction } from './counter.js'

const actions$ = new Subject<CounterAction>()
const stop$ = new Subject<void>()
const model$ = createCounter(actions$, stop$)

const subscription = model$.subscribe(render)
```

The [counter](../tests/rd-08/counter.ts) uses named imports from `rxjs`. Follow the values from `merge` through `scan` to see how user actions and ticks update the same state. The clock observes just the active period or `null`. That is why a new step size can change the next count without moving the next tick. The offline builder resolves the same imports locally through an import map.

### What changed and why

| Decision | BioPhoton reference | RD-08 experiment |
| --- | --- | --- |
| First tick after Start or a speed change | [`timer(0, tickSpeed)`](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis/blob/480925e55aa34a4d97242d53cecbae5c9a3da0a7/index.ts#L76-L79) schedules a tick immediately. | `timer(ms, ms)` waits a full period. Changing a setting alone never increments the count. |
| What controls the clock? | Separate running and period selections combine to select the timer. | One projection produces the active period or `null`. Consecutive equality prevents unrelated edits from restarting the clock. |
| Who computes the next count? | [A tick samples state and submits a count update](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis/blob/480925e55aa34a4d97242d53cecbae5c9a3da0a7/index.ts#L90-L98). | The clock sends only a Tick action. A pure reducer applies the current direction and step. |
| Who owns the connections? | The example creates a feedback Subject and subscribes at application scope. | Feedback belongs to one shared execution. Stop or the final disconnect tears down the active timer. Invalid step and period inputs are ignored. |

**A measured difference.** Start at frame 1 with a period of 5 and change it to 4 at frame 4. The immediate policy ticks at 1, 4 and 8. The full-period policy first ticks at 8. The [comparison](../tests/rd-08/counter.test.ts) runs both timing expressions on RxJS 7.8.2. It tests our policy choice independently of the original application's runtime.

## Verification

From the repository root, use Node.js 22 or later.

```bash
npm ci
npm run test:rd-08
npm run example:rd-08
npm test
```

| Evidence | Scope |
| --- | --- |
| [11 examples of composition](../tests/rd-08/composition.test.ts) | Timeout order, key admission, page boundaries, stale controls, schedule ordering, late responses, error recovery, sharing and teardown |
| [Two QuickCheck-style properties](../tests/rd-08/properties.test.ts) | 100 histories per property by default. Check Snake moves against perpendicular vectors and navigation against an independently enumerated list of page starts. |
| [Three counter checks](../tests/rd-08/counter.test.ts) | Compare first-tick policies and verify period changes, step, direction, set, pause, reset, sharing and disconnection. |

For a longer run after compilation, use `FC_SEED=314159 FC_RUNS=1000 node --test dist/rd-08/properties.test.js`. To reproduce a shrunk failure, select its test with `--test-name-pattern` and supply the reported `FC_SEED` and `FC_PATH`.

**Boundaries of the evidence.** The examples test RxJS 7.8.2 and the existing family dispatchers under controlled event ordering. The tests use virtual clocks and simulated responses. They do not measure browser timing precision or a production server. The first-turn rule, page-reset policy and delayed first tick are explicit design choices. Other intentions can justify different policies. No new public operator is required.

## Essential Statements

> **An operator defines local behavior. Its position in a workflow determines which events it can observe and which behavior it can influence.**

> **Understanding the components of a system is the beginning. Understanding their relationships is what allows us to predict the behavior of the system.**

> **A reactive workflow is the composition of individual operator responsibilities to fulfill a common intention.**

> **Different application domains expose different reactive problems, but the underlying reactive computation model remains the same.**

These four statements extend the [Operator composition collection](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#operator-composition). The earlier [Essential Statement 8](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#what-moves-and-what-stays-the-same) expresses the common principle.

> **The domain can change. The RxJS machine stays the same.**
