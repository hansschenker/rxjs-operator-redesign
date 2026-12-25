# RD-07 — Eight Responsibility Areas and the five-level hierarchy

*Hans Schenker and ChatGPT (OpenAI) · 25 December 2026 · RxJS 7.8.2*

A packing station has received eight readings. Two Batches are being processed and two more are still open. Someone presses **Stop**. Should the station finish the work it has accepted, or cancel it immediately?

The answer depends on **where we put Take**. To predict the result, we need to know which values Take admits, when Buffer releases a Batch and how Flatten manages active Branches. These are three different responsibilities in one workflow.

[Find a family](#eight-responsibility-areas) · [Compare the three examples](#five-levels-three-practical-examples) · [Follow Stop through the workflow](#what-does-stop-mean) · [Run the tests](#verification)

## Essential Statement

> **A Responsibility Area tells us where to look. A Family tells us what to do. A Policy tells us how to do it. A Parameter tells us under which conditions. An Invariant tells us what must always hold.**

## Eight Responsibility Areas

A **Responsibility Area** groups families that answer related questions. Start with the decision your workflow needs to make. Each family has one primary place in this proposed teaching model, even when it affects several parts of the workflow.

| Area | Question | Families and implementations |
| --- | --- | --- |
| RA-01 · **Source Creation** | Where do values originate and what starts production? | [F01 `fromD`, F02 `generateD`, F03 `clockD`, F04 `sourceD`, F05 `emptyD`](../src/families/source.ts) |
| RA-02 · **Value Processing** | Which values pass through, how do they change and what do we remember? | [F06 `mapD`, F07 `filterD`](../src/families/values.ts), [F08 `takeD`, F09 `skipD`](../src/take-skip/index.ts), [F10 `distinctD`, F11 `quantifyD`, F12 `aggregateD`, F13 `scanD`](../src/families/values.ts) |
| RA-03 · **Segmentation** | Which values belong to the same Batch, live Chunk or keyed group? | [F14 `bufferD`, F15 `windowD`, F16 `groupD`](../src/families/segmentation.ts) |
| RA-04 · **Coordination** | How do sources and Branches cooperate, overlap or wait? | [F17 `flattenD`](../src/families/coordination.ts), [F18 `expandD`](../src/families/segmentation.ts), [F19 `combineD`, F20 `forwardD`](../src/families/coordination.ts) |
| RA-05 · **Lifetime** | What follows an error, an empty result or a successful completion? | [F21 `errorD`, F22 `fallbackD`](../src/families/lifetime.ts) / [`defaultIf`](../src/fallback/index.ts), [F23 `retryD`, F24 `repeatD`](../src/families/lifetime.ts) |
| RA-06 · **Time** | When can a value pass, how long did it take and when is it too late? | [F25 `gateD`, F26 `delayD`, F27 `timeD`, F28 `timeoutD`](../src/families/time.ts) |
| RA-07 · **Distribution** | Which consumers share an execution, who connects it and what can a late arrival see? | [F29 `publishD`, F30 `shareD`](../src/families/distribution.ts) |
| RA-08 · **Communication** | How do we insert values, observe effects, represent notifications or schedule activation and delivery? | [F31 `insertD`, F32 `effectD`, F33 `notificationD`, F34 `scheduleD`](../src/families/communication.ts) |

**What we counted.** [RD-04](RD-04-FUNDAMENTAL-FAMILIES.md) assigns 114 pipeable names, 28 creation or static functions and two source constants to 34 candidate families. The 144 entries count names by role. [RD-05](../docs/IMPLEMENTATION-GUIDE.md) gives each family an executable interface. The eight areas above organize those families for discovery. They leave the inventory, exports and file layout intact.

**Why a family can cross an area boundary.** Take selects a portion of a sequence, so look in Value Processing. Its `until` policy also changes the lifetime of the upstream connection. Conversely, `expandD` lives in `segmentation.ts`, yet a Branch value can start another Branch recursively. That decision puts it under Coordination here. The ninth module, [`types.ts`](../src/families/types.ts), checks TypeScript contracts across areas at compile time.

[CF-08](https://github.com/hansschenker/rxjs-cf/blob/4795b1346152e3deb49566bbb2aad4324fa59181/docs/CF-08.md) asks seven architectural questions about a reactive system. [CF-20](https://github.com/hansschenker/rxjs-cf/blob/4795b1346152e3deb49566bbb2aad4324fa59181/docs/CF-20.md) examines overlapping operator responsibilities. RD-07 uses those ideas to help a reader find a starting family in this repository.

## Five levels, three practical examples

Read down a column to design one step. Read across a row to see how a signal, two numbers and a function with a limit lead to different tests.

| Level | Question | A · Stop collecting | B · Form overlapping Batches | C · Process up to three at once |
| --- | --- | --- | --- | --- |
| 1. **Responsibility Area** | Where should I look? | Value Processing | Segmentation | Coordination |
| 2. **Family** | What job needs doing? | Take · `takeD` | Buffer · `bufferD` | Flatten · `flattenD` |
| 3. **Policy** | Which behavior do I choose? | `until` · stop on a signal | `count` · group by arrivals | `merge` · allow overlap |
| 4. **Parameterization** | What supplies the rule or limit? | `stop$` · a control source | `5, 2` · size and stride | `project, 3` · Branch factory and concurrency limit |
| 5. **Invariant** | What must every valid execution preserve? | The first control `next` while active completes Take. No later reading passes. | A Batch starts at positions 1, 3, 5, … and contains at most five consecutive readings. | At most three Branch subscriptions are active at once. Further arrivals wait for capacity. |

[RD-06](RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md#read-the-policy-type-as-a-question) explains how to read a Policy Type. At level 3 we name the selected strategy by its tag. Level 4 supplies the remaining arguments. Together they form the complete policy tuple, such as `['count', 5, 2]`. The invariant is a claim we can test independently of that tuple.

### A · `takeD('until', stop$)`

Readings 1 through 9 are due at virtual frames 1, 3, …, 17. Stop sends `false` at frame 16. Take forwards 1 through 8 and completes at 16. **The arrival is the signal.** Its payload can be false. If the control source only completes, reading 9 still passes.

### B · `bufferD('count', 5, 2)`

Five limits the size of each Batch. Two measures the distance between starts. When Take completes, Buffer releases both unfinished Batches. If the consumer cancels the connection instead, Buffer discards them.

| Batch | Readings | Ready at frame | Reason |
| --- | --- | ---: | --- |
| 1 | `[1, 2, 3, 4, 5]` | 9 | Full |
| 2 | `[3, 4, 5, 6, 7]` | 13 | Full |
| 3 | `[5, 6, 7, 8]` | 16 | Input completed |
| 4 | `[7, 8]` | 16 | Input completed |

### C · `flattenD('merge', project, 3)`

Each Branch takes ten virtual frames to acknowledge a Batch by its first reading. Branches start at frames **9, 13, 16 and 19**. The fourth Batch is ready at 16 but waits until the first Branch completes at 19. The limit counts active subscriptions. It places no bound on how many Batches can wait.

## What does Stop mean?

Both workflows use separate, on-demand executions. Nothing starts until subscription and no execution is shared. In the [virtual-time tests](../tests/rd-07.test.mjs), the test scheduler supplies the clock for `timer`.

```ts
import { map, timer, type Observable } from 'rxjs'
import { bufferD, flattenD, takeD } from '../src/index.js'

const project = (batch: number[]) => timer(10).pipe(map(() => batch[0]))

export function station(readings$: Observable<number>, stop$: Observable<unknown>) {
  const finishAccepted$ = readings$.pipe(
    takeD('until', stop$),
    bufferD('count', 5, 2),
    flattenD('merge', project, 3)
  )

  const cancelNow$ = readings$.pipe(
    bufferD('count', 5, 2),
    flattenD('merge', project, 3),
    takeD('until', stop$)
  )

  return { finishAccepted$, cancelNow$ }
}
```

| Placement of Take | What happens at frame 16? | What does the consumer see? |
| --- | --- | --- |
| **Before Buffer** | Buffer receives `complete` and releases both partial Batches. Flatten finishes active and queued work. | `1` at 19, `3` at 23, `5` at 26, `7` at 29, then completion at 29 |
| **After Flatten** | Take completes the result and unsubscribes upstream. The two active timers are cancelled and both partial Batches are discarded. | Completion at 16 with no acknowledgements |

**The placement of Take decides who receives completion.** Completion travels downstream. Cancellation travels upstream. Ask which stage still owes the consumer a result when Stop arrives.

## Verification

After `npm ci`, run `npm test` for the full suite. To run only the [four RD-07 checks](../tests/rd-07.test.mjs), use `npm run build` followed by `node --test tests/rd-07.test.mjs`.

The checks observe control and data subscriptions, Batch membership, Branch start and teardown frames, replies and completion. They verify these examples against the current dispatchers. The eight-area grouping remains a teaching proposal. For generated inputs and independent models, see [RD-06](RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md).
