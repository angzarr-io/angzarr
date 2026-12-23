# Requirements are Gherkin rules

A requirement of angzarr is one `Rule:` in a feature file of the `angzarr-project` repository (`features/`). Where the
`linked-intent-dev` skill says EARS spec, spec line or `{node}-specs.md`, read `Rule:`; no specs file is written. The
skill's advice on wording, scope and stable IDs holds.

Where a rule exists, it wins over any README, design document or decision that says the same thing. The commit that adds
a rule deletes what it replaces: the README's text for it, the feature header's, and comments that restate it. A commit
that puts existing scenarios under rules leaves fewer words than it found.

## One requirement, one rule

```gherkin
  @BUS-ORDER-001
  Rule: When an event handler fails on an event for good, it is given no later event of that stream until that event is handled or an operator deletes its letter

    A later event handled first would break the order. What happens to its other streams is another rule's.

    @C-1158
    Scenario: ...
```

- **The title is the requirement.** One behaviour, one sentence, in the features' own words: "When ..., ...",
  "While ..., ...", "If ..., then ...", or a plain statement when it always holds.
- **It says what, never how.** If a change of implementation would change the wording, it is too low. Names in the
  public contract (messages, status codes, reason keys) are what, not how.
- **A rule is what the owner would say aloud**, not each case of it. Several scenarios usually share one.
- **The ID is a tag on the rule**, `@<AREA>-<NNN>`. The area names a part under `docs/intent/`.
- **The text beneath** says why, and what the rule does not cover. It adds no requirement.
- **The scenarios are examples that pin the rule**: the fewest that do, and at least one. Prefer a row or a merge to a
  new scenario. Each keeps its own `@C-NNNN`.

## Existing scenarios

- A scenario under no rule still binds. When its part is reviewed it goes under a rule, is merged into another, or is
  proposed to the owner for removal with the code only it needs.
- Before writing a rule, search for one that covers, limits or contradicts the behaviour. If it is the same requirement,
  add a scenario to that rule. Changing or removing a rule's title is the owner's decision: quote it and ask.
- **A `Rule:` takes every scenario below it until the next `Rule:`**, whatever the indentation. Scenarios under no rule
  stay at the top of the file. A commit that groups scenarios lists the IDs each rule took, and does not re-indent.
- A rule stands once, in one file. A scenario moved to another file may run differently (angzarr's `SERVED` list goes by
  file name) or not at all (each directory has its own runner). Check both.

## State

A rule carries no state. angzarr lists each scenario it does not run, with the reason, in its `tags` modules
(`tags::TAGGED`). A rule is met when none of its scenarios is listed there. Deferred or withdrawn work has no rule; say
so to the owner.

## Links

- Code cites the rule once, where the behaviour starts: `// @spec BUS-ORDER-001`, in place of a decision or scenario
  number there. A unit test cites a rule only when no scenario pins it.
- Rules and scenarios are committed and pushed first, on a branch of `angzarr-project` that is not rebased afterwards.
  angzarr's pin moves to that commit at the second stop, on a branch, with the failing tests; every other scenario the
  move brings in is bound or listed in the same commit. `main` takes it when it is green.
- Before work is called done, show the searches: each `@spec` ID is a tag on exactly one rule; each rule has an ID and a
  scenario; and name any rule whose scenarios angzarr does not run.

## At the stops

These three replace the skill's stops after each phase.

1. **Design and rules**: the design, each rule's title and reason, one line for each planned scenario. Beforehand a
   separate reader gets only the titles and texts of the new rules and of the others in their area. Every second reading
   or conflict it finds is shown to the owner with the proposed fix.
2. **Scenarios and tests**, in full, failing for the right reason. Their assertions then change only with the owner's
   agreement.
3. **Code.**
