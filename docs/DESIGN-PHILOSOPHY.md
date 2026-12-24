# Stable Core, Open Behavior (SCOB)

*Hans Schenker and ChatGPT (OpenAI) · 24 December 2026*

> **The number of core operators remains constant, while the number of supported behaviors remains extensible.**

## Research objective

Can we express approximately 117 RxJS operator names through approximately 30 parameterized behavioral abstractions? The counts are a working hypothesis, not an inventory claim or a quota. The scope of the inventory (creation, pipeable operators, aliases, deprecated exports) must be fixed before measuring coverage.

The core should stabilize once its fundamental responsibilities have been discovered and verified. A new variation of an established responsibility should extend that family rather than add another core operator. A genuinely new responsibility would be grounds to reconsider the proposed core; we must not hide a different operation behind an unrelated parameter just to meet a numerical target.

**Behavior = Strategy + Policy + Parameterization**

| Layer | Responsibility | Evolution |
| --- | --- | --- |
| Core operator | Fundamental reactive responsibility and protocol | Stable after validation |
| Built-in strategy and policy | Standard behavioral decisions | Extensible |
| User-defined strategy and policy | Additional domain-independent decisions | Open through typed contracts |
| Parameterization | Concrete values, sources, schedulers and user functions | Chosen per workflow |

A parameter specializes an existing rule. A policy extension introduces a new rule that still satisfies the family contract. An open policy contract is more than a closed list of string discriminants.

## Consolidation and extensibility

In the initial Take study, count, last, while and until are four policies of one candidate family. For example:

```ts
source$.pipe(takeD('count', 5))
source$.pipe(takeD('while', predicate))
source$.pipe(takeD('until', stop$))
```

A prospective extension point could accept a typed user-defined termination policy (the notation below is a design sketch, **not** an implemented API):

```ts
source$.pipe(takeD('custom', myTerminationPolicy))
```

The engine retains responsibility for managing notification delivery and resource lifetime. The policy makes decisions within an explicit contract. For a prefix-taking policy this might be a decision to admit a value, omit the boundary value, or complete after admitting it. A control source may also initiate termination independently of data arrivals. A Last policy has different buffering requirements, so sharing a name alone is not proof of a common implementation.

Three research levels:

1. Consolidation: expose several native variants through one typed interface.
2. Parameterization: make their behavioral choices explicit and reusable.
3. Open extension: let users add conforming policies without changing the core or mutating a global registry.

The existing `defaultIf`, `takeD` and `skipD` are initial case studies. The open policy API and the approximately 30-operation core are future research, not completed implementations.

## Design invariants

- Core stability: normal behavioral extension does not add or modify a core operator.
- Local extension: a user supplies a policy through its typed interface; no global mutation is required.
- Semantic responsibility: an extension must stay within its family's specified responsibility, rather than accept arbitrary unrelated operators.
- Protocol preservation: no delivery after termination or unsubscription; correct error, completion and teardown handling.
- Time and lifetime: make trigger sources, scheduling, cancellation, state ownership and sharing explicit. Execution state is private per subscription unless sharing is explicitly selected.
- Composition and type safety: preserve output contracts, type inference and composability.
- Verifiability: define independent behavioral obligations for built-in and custom policies.

## Clean abstraction and the Open–Closed Principle

The Open–Closed Principle applies to functional interfaces as well as classes: a stable abstraction can be extended by supplying conforming functions and policies, without modifying its core implementation. Single responsibility, separation of concerns, DRY and composition support the same objective. Fewer names alone do not establish simplicity; overload complexity and the discoverability of policy choices must also be evaluated.

[rxjs-clean-code](https://github.com/hansschenker/rxjs-clean-code) studies implementation complexity. [rxjs-operator-redesign](https://github.com/hansschenker/rxjs-operator-redesign) studies abstraction and interface complexity. Both preserve executable precision while making reactive computation easier to understand.

## Discovery → Design → Verification

The structure is discovered through comparison of existing behaviors. Its representation is deliberately designed. Its correctness is independently verified.

| Phase | Work | Evidence |
| --- | --- | --- |
| Discovery | Observe native RxJS 7.8.2 behavior; compare responsibilities, identify invariants and variations; challenge family boundaries | Inventory, traces, counterexamples and candidate family specifications |
| Design | Choose the family boundary; specify strategy, policy and parameters; design typed extension contracts and execution ownership | Typed API, behavioral specification, lifecycle and timing rules |
| Verification | Compare redesigned and native behavior within the declared scope; test custom-policy contracts independently | Expected traces, subscription traces, compile-time checks, property-based and model-based tests |

Discovery may invalidate a proposed grouping. Design may reveal a more usable representation. Verification may reveal an overlooked difference, returning us to discovery or design. Our earlier teaching method, **Intuition → Specification → Verification**, remains compatible: intuition helps discover the structure, specification makes the design precise, and verification checks it.

For example, compare count-based Take with notifier-based Take. Count-based Take responds to data arrivals; notifier-based Take responds to a separate control source. Both can terminate a prefix, but a notifier completing without a value must not be confused with a notifier emitting. Check values, ordering, completion, errors and upstream cancellation, including synchronous sources, empty sources and independent subscriptions. Do not use a common name as evidence of semantic equivalence.

## Essential Statements

### Operator consolidation

- **A new behavioral variation does not necessarily require a new abstraction. It may require only a new parameterization.**
- **Reducing the vocabulary of a system does not require reducing its expressive power.**

### Behavioral extension

- **An operator family should define the boundaries of a behavior, not the limits of its possible variations.**
- **A well-designed behavioral abstraction allows users to extend its capabilities without extending its vocabulary.**
- **Parameterization turns a predefined behavior into a reusable abstraction; extensibility turns it into a platform for new behaviors.**

### Stable Core, Open Behavior

- **The number of core operators remains constant, while the number of supported behaviors remains extensible.**
- **The core defines what is fundamental. Extensions define what is possible.**
- **A mature abstraction grows in capabilities without growing in vocabulary.**
- **Keep the algebra stable and the behavioral space open.**

### Clean abstraction

- **Clean Code reduces the complexity of an implementation. Clean Abstraction reduces the complexity of using that implementation.**
- **The Open–Closed Principle applied to a reactive operator algebra means keeping its fundamental operations stable while allowing their behaviors to evolve.**

### Discovery, design and verification

- **An abstraction is discovered by recognizing what remains invariant when everything else varies.**
- **Do not decide in advance how many abstractions a system needs. Discover them through the analysis of its behaviors.**
- **The structure is discovered. Its representation is designed. Its correctness is verified.**

These statements preserve the wording of our 24 December discussion. They articulate design goals and a research method, not empirical proof of a minimal operator basis.
