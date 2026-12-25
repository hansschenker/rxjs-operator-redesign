# RxJS Operator Redesign

*Generalizing reactive operators through Strategy, Policy and Parameterization.*

> **Behavior = Strategy + Policy + Parameterization**

Our objective is to reduce the complexity of the operator interface while preserving the expressiveness of reactive computation.

**Reference implementation** — RxJS 7.8.2. **Status** — Experimental redesign study, initiated 24 December 2026.

## Why redesign?

A reactive operator family shares a computational responsibility. Its members vary in strategies, policies or parameterizations. Once we recognize these relationships, we can make the choices explicit in a generalized, type-safe interface.

We build on the [Conceptual Foundations](https://github.com/hansschenker/rxjs-cf), the [RxJS Vocabulary](https://github.com/hansschenker/rxjs-vocabulary) and the [Operator Toolbox](https://github.com/hansschenker/rxjs-operator-toolbox). This repository is the research and verification home for operator redesign. The Toolbox contains practical reusable operators and interactive examples.

## Stable Core, Open Behavior (SCOB)

**The number of core operators remains constant, while the number of supported behaviors remains extensible.**

Our research hypothesis is that approximately 117 operator names could be represented by approximately 30 core behavioral abstractions. The final core must emerge from discovery and verification, not from a numerical quota. Built-in policies and user-defined extensions should grow without growing the core vocabulary. An open, typed policy contract is a further research goal beyond the initial closed dispatchers.

[Design philosophy, extension contracts and Essential Statements](docs/DESIGN-PHILOSOPHY.md)

## Initial case studies

| Case | Common strategy | Redesigned interface |
| --- | --- | --- |
| RD-01 | Provide a fallback | `defaultIf` |
| RD-02 | Take values | `takeD` |
| RD-03 | Skip values | `skipD` |
| RD-04 | Discover fundamental operator families | [34 candidate families](research/RD-04-FUNDAMENTAL-FAMILIES.md) |
| RD-05 | Implement parameterized family prototypes | [Executable policy dispatchers](docs/IMPLEMENTATION-GUIDE.md) |
| RD-06 | Verify 12 operator families | [Family, Strategy, Parameter and Invariants](research/RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md) |
| RD-07 | Find a family by responsibility | [Eight Responsibility Areas and the five-level hierarchy](research/RD-07-RESPONSIBILITY-AREAS.md) |
| RD-08 | Compose families into a workflow | [Operator Composition · Snake and Dynamic Server-Side Pagination](research/RD-08-OPERATOR-COMPOSITION.md) |

### RD-01 — Fallback operators

```ts
request$.pipe(defaultIf('error', []))
request$.pipe(defaultIf(['empty', 'error', 'nullish'], []))
scores$.pipe(defaultIf(score => score < 0, 0))
```

One fallback strategy supports four policies: empty completion, source error, nullish value and a user-supplied predicate. A static default or lazy factory supplies the parameterization. The implementation materializes the source notifications and uses native operator composition to preserve cancellation.

[Implementation](src/fallback/index.ts) · [Error example](src/fallback/example.ts) · [Verification](tests/fallback.test.mjs) · [Original Toolbox study](https://github.com/hansschenker/rxjs-operator-toolbox/tree/main/fallback)

### RD-02 and RD-03 — Take and Skip

D stands for Dynamic, as proposed by Hans Schenker. The generalized interface chooses the applicable native behavioral policy when the workflow is described. An Until notifier can dynamically control a running execution. Changing the chosen policy on an already active execution would require a separate higher-order design.

| Policy | Take | Skip |
| --- | --- | --- |
| Count | `takeD('count', 3)` | `skipD('count', 3)` |
| Last | `takeD('last', 3)` | `skipD('last', 3)` |
| While | `takeD('while', x => x < 5)` | `skipD('while', x => x < 5)` |
| Until | `takeD('until', stop$)` | `skipD('until', start$)` |

Eight native operator names become two generalized interfaces. The behaviors keep their distinct timing, state and termination requirements, including the inclusive option for Take While. The initial realization delegates to native RxJS operators and preserves type narrowing for non-inclusive type-guard Take While.

The Until policy also expresses time-based boundaries using a timer source, such as `takeD('until', timer(5000))`.

[Implementation](src/take-skip/index.ts) · [Type checks](src/take-skip/types.ts) · [Verification](tests/take-skip.test.mjs)

## RD-04 — Fundamental operator families

The first complete public-API inventory of RxJS 7.8.2 identifies **114 pipeable names across the root and operator entry points (110 distinct function identities), with 29 candidate families containing pipeable members**. Including 28 root creation/static functions and two source constants gives 144 qualified name/role entries in **34 candidate families**. Five are creation-only. This is a working discovery result, not a minimality proof or a finished generalized API.

[Research report](research/RD-04-FUNDAMENTAL-FAMILIES.md) · [Complete inventory](research/INVENTORY.md) · [Machine-readable catalog](research/inventory.json) · [Verification tests](tests/family-discovery.test.mjs)

## RD-05 — Executable family dispatchers

All 34 candidate families now have executable TypeScript prototype interfaces. The functions use the original takeD/skipD approach: discriminated tuples or typed overloads select a native RxJS strategy. The original fallback, take and skip remain, and take also supports first match, last match and positional selection. Singleton families expose the existing groupBy and expand unchanged through typed aliases.

[Implementation guide and examples](docs/IMPLEMENTATION-GUIDE.md) · [Source modules](src/families) · [Implementation verification](tests/generalized-families.test.mjs)

The three layers remain distinct: family discovery, executable policy dispatch and future open user-defined policy contracts. These prototypes cover the representative policies in the guide, not every historical RxJS overload. They do not yet implement SCOB's custom-policy engine.

## RD-06 — Family, Strategy, Parameter and Invariants

> **A family names the decision. A strategy says how to make it. A parameter supplies the rule or limit. An invariant tells us what must remain true when the inputs change.**

What decides when Take finishes? A number can limit the prefix or the retained suffix. A predicate tests each arrival until it fails. A signal lets a separate source close the connection. [Read the policy types](research/RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md#read-the-policy-type-as-a-question) and predict the first difference in each pair of examples.

RD-06 checks 12 families against independent models and RxJS 7.8.2. The same 12 QuickCheck-style properties and 11 fixed examples run against the RD-05 exports and a narrower test-only proposal. Use `npm run test:rd-06` for the comparison. The full `npm test` also includes it.

[Analysis and replay instructions](research/RD-06-FAMILY-STRATEGY-PARAMETER-AND-INVARIANTS.md) · [Typed proposals](tests/rd-06/proposal.ts) · [Inference checks](tests/rd-06/types.ts) · [Property tests](tests/rd-06/contracts.test.ts) · [Offline Batch and Chunk comparison](research/rd-06-batches.html)

## RD-07 — Responsibility Areas

When someone at a packing station presses Stop, should the workflow finish processing the readings already collected or cancel the work in progress? Follow the same three calls through two different workflows. Moving `takeD('until', stop$)` changes whether Buffer and Flatten receive completion or cancellation.

[Eight areas and 34 families](research/RD-07-RESPONSIBILITY-AREAS.md#eight-responsibility-areas) · [Five levels and three practical examples](research/RD-07-RESPONSIBILITY-AREAS.md#five-levels-three-practical-examples) · [Run the examples](tests/rd-07.test.mjs)

## RD-08 — Operator Composition

Snake is moving right. The player presses Up and Left before the next tick. Which input should win? Now change a filter on page 7. Which request may update the table? [RD-08](research/RD-08-OPERATOR-COMPOSITION.md) compares the first legal turn with the latest complete query. It examines how operator order changes what each step can observe, remember and cancel.

[Snake Game](research/RD-08-OPERATOR-COMPOSITION.md#uc-01--snake-game) · [Dynamic Server-Side Pagination](research/RD-08-OPERATOR-COMPOSITION.md#uc-02--dynamic-server-side-pagination) · [TypeScript and tests](tests/rd-08)

Use `npm run test:rd-08` to replay the examples and generate new input histories. The pagination example includes page size, First, Backward, Forward and Last, sorting, filtering, request cancellation and recovery.

[Dynamic counter](research/RD-08-OPERATOR-COMPOSITION.md#companion-experiment--dynamic-counter) · Run `npm run example:rd-08` and open `dist/rd-08/counter.html` offline. This companion experiment builds on [BioPhoton’s teaching example](https://github.com/BioPhoton/rxjs-operating-heavily-dynamic-uis). Change the period, direction and step to discover which edits replace the clock.

## Research method

**Discovery → Design → Verification**

The structure is discovered. Its representation is designed. Its correctness is verified.

This research methodology complements our teaching method, **Intuition → Specification → Verification**. Discover invariant responsibilities by comparing native behaviors, design the typed family and its extension contracts, then verify behavior and lifecycle obligations independently. Counterexamples return us to an earlier phase.

1. Identify the family's shared responsibility.
2. Classify strategies and behavioral policies.
3. Identify the parameters required by each policy.
4. Specify the typed interface and its notification, timing, state, sharing, cancellation and termination behavior.
5. Implement the redesigned operator using native composition or an explicitly justified new implementation.
6. Verify output histories, subscription lifetimes, type inference and errors against the RxJS 7.8.2 reference behavior.

An API with fewer names still needs a complete specification of its behavioral choices. Current tests provide finite witnesses and regression checks; a claim of general semantic equivalence requires a defined scope and corresponding evidence.

## Verification

```bash
npm ci
npm test
npm run example:fallback
```

The build uses strict TypeScript 5.8.3. The tests cover each initial case, including timing, early cancellation, source errors, callback failures, independent execution state and GlobalConfig diagnostics. The fallback suite also enumerates 992 finite histories over all 16 policy combinations and both terminal kinds.

## Future research

RD-04 discovers candidate families across the full public inventory. RD-05 provides executable dispatcher prototypes. Each candidate still requires complete per-overload specifications and verification before being treated as a stable supported redesign. Runtime policy reconfiguration, transactional coordination and a smaller computational basis are separate research questions.

## Contributors

- **[Hans Schenker](https://github.com/hansschenker)** — project initiator, research direction and operator redesign concepts.
- **[ChatGPT (OpenAI)](https://chatgpt.com/)** — AI co-author, operator design, TypeScript implementation, documentation and verification.

See the [project contributor list](CONTRIBUTORS.md). Credit for RxJS belongs to its authors and contributors.
