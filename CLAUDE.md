# angzarr

One Cargo workspace for angzarr's Rust: the shared core (`angzarr-proto*`,
`-ports`, `-bus`, `-bus-nats`, `-bus-rabbitmq`, `-store-remote`, `-coordinator*`, `-reads`,
`-yaml`, `-store-transfer`, `-scenario-tags`), the client router (`angzarr-router`),
the in-process runtime (`angzarr-embedded*`, `angzarr-store-sqlite`,
`sqlite-store-opener`) and the code generator (`angzarr-build`,
`angzarr-codegen`, its fixture apps `angzarr-build-*-app`, and `angzarr-cli`,
the `angzarr` command). They were five repositories; their
histories are not here. README.md has the crate and licence table. The generic
substrate (`coded-diagnostic`, `presentation`, `os`, `file-system`, `file-lock`,
`test-dir`) is rust-support's, not this workspace's.

The spec (`proto/` and `features/`) is the `angzarr-project` cargo package, a
git dependency pinned by full commit in the root `Cargo.toml` (Cargo.lock is
the only pin): build scripts and tests read it through
`angzarr_project::proto_dir()` and `features_dir()`, so building needs
`protoc` on `PATH` and github.com reachable. To build against a local
checkout of the spec, `cargo local-pins angzarr-project` writes the
gitignored `[patch]`; there is no other override. Its rev moves only by a
deliberate spec bump: a patched spec is in the commit hooks' repin set, so
`cargo local-pins clear` before committing (post-commit patches rust-support
back).

## Layout and dependencies

- **Flat `crates/<crate-name>`.** The family (core, router, embedded, build,
  platform) is the name prefix, not a directory. Crates reach each other by
  `path` dependency. There is no pin, no `[patch]`, no lockstep check; a change
  to a core crate must keep every dependent green in the same commit.
- Never add a git dependency on this repository's own crates. Third-party crates
  come from crates.io only, but for rust-support (github.com/benjaminabbitt/rust-support,
  the generic substrate: `coded-diagnostic`, `presentation`, `test-dir`, `os`,
  `file-system`), the one git source `deny.toml` allows, pinned by full commit in
  the root `Cargo.toml` (all of its crates at the one rev). Its error crate is
  `coded-diagnostic`, imported as `coded_diagnostic`.
- **rust-support follows its local checkout** (`cargo local-pins`, wired in
  lefthook.yml; the home config names the checkout, `cargo local-pins config show`):
  the working tree is patched to it, the pre-commit hook moves the pin to its HEAD
  and commits the unpatched lock, the post hooks patch again. Never commit a
  patched Cargo.lock (the hooks refuse it); push rust-support before angzarr.
- **A new dependency** is named, with why, in the docs of the crate that takes
  it, and passes `just lint-deps`. Third-party licences must be permissive;
  copyleft fails the gate. Changing `deny.toml` needs a stated reason.
- **Crates know no application.** Anything specific to one application belongs in
  that application's repository. Every `pub` item of a core crate has a non-test
  caller in the workspace or a named consumer.
- **angzarr is a library; the host is in control (IoC).** A crate never opens its
  own connections or clients, reads env vars, config files or well-known paths,
  starts a runtime or threads, installs global state (subscriber, panic hook,
  signal handler), or binds a socket. It takes them from the host (a NATS client,
  a tonic channel or listener, held-open DB connections, a `Wait`, a meter), and
  every default is overridable and inert (no waiting, measuring or I/O), but for
  the App's limit on a call of business logic (`AppBuilder::logic_within`, on at
  30 seconds, timed on the host's `Time`: without it a hang is silent); anything
  active (threads, clocks, connections, randomness) is the host's. A host-given
  capability (time, randomness, files, credentials, connections) has one trait,
  in angzarr-ports or rust-support, never a crate's own. Opt-in launching (the
  child host) is allowed.
  Tests build a component the way a host does, passing in what it uses, and
  where a resource is the contract (connections opened, threads started) a test
  counts it: results alone never show a per-call connection.
- A crate that touches files does it through rust-support's `file_system::Fs`
  (as `sqlite-store-opener` does), and a test's files live under a
  `file_system::Rooted::temp` filesystem or a `test_dir::TestDir`, never a bare
  `temp_dir().join(..)`.
- `angzarr-embedded` and `angzarr-router` must keep building for
  `wasm32-unknown-unknown` (`just wasm`, `just wasm-router`).
- Only the root `Cargo.toml` profiles apply: `dev` and `test` build the
  workspace's crates at `opt-level` 0 and every dependency at 2, with `debug = 0`
  (built for build speed); `release` is size-optimised with `panic = "abort"`.
  Every non-production build is `dev` or `test` (`build`, `build-portable`,
  `wasm`, `wasm-router`); angzarr-build's `tests/local` apps, workspaces of
  their own, repeat the `dev` and `test` profiles. The `angzarr-project` rev moves only when the spec itself is bumped,
  never in passing.
- The codegen constants `ANGZARR_EMBEDDED_REV` and `ANGZARR_BUILD_REV` name a
  commit already on main: a generated app is an external consumer. Move them in
  a later commit, and only when generated output changes
  (`ANGZARR_BLESS=1 cargo test -p angzarr-codegen` rewrites every golden). What a
  scaffolded app calls that they lack is listed as `not-at-the-pins` beside them;
  `just lint` (`scripts/scaffold-pins.sh`) fails on an unlisted one, and on the list
  itself in a change made after main has it.
- **A shipped migration is never edited, even pre-release** (not even a
  comment: its checksum is in every consumer's ledger, and a changed one is
  refused at open). A schema change is a new migration after the last one;
  `every_shipped_migration_is_pinned_at_its_bytes` pins each file. Collapsing
  them to one per release is the owner's call, at release.
- Each package-level field (`edition`, `rust-version`, `version`, `authors`) is set
  in the crate's own manifest; families differ (editions 2021 and 2024). Keep
  resolver 2.

## Licences: the table is `licences.tsv`

Every crate, and every file outside crates/ that does not say otherwise, is
`Apache-2.0 OR BSD-3-Clause`.

- A new crate gets a row in `licences.tsv` **before** it gets code, and states
  its own `license` (nothing is inherited from the workspace). Then
  `scripts/licences.sh apply`, which writes the Cargo field, the crate's
  `LICENSE-APACHE` and `LICENSE-BSD` and the README table; `just licence-check`
  (part of `just lint`) fails on any disagreement. Never edit those three by hand.
- Licence text is the owner's: do not paraphrase it, and do not call truncating
  history a revocation.

## Gates

Use `just`, never plain cargo for the gates; `just --list`. Each gate prints one
`ok` line, or `FAIL`, the extract and a log in `target/logs/<gate>.log`
(`VERBOSE=1` shows all). `just test` runs cargo-nextest (targets with
`harness = false` run by `cargo test`); `just test-pkg <crate>...` is the quick
loop; deleting a stream is for good, and is the cargo feature `delete` (off by default). A history-destroying operation is visible in every build and, where it is not enabled, says so: without `delete`, `Delete`, `Kernel::delete_stream` and `App::delete_stream` exist and answer that deleting is not enabled, removing nothing, and the code that removes history is compiled only with the feature. `just check` lints and tests in BOTH flavours (`lint-delete`, `test-delete` beside `lint`, `test`), the second with every optional capability on (the justfile's `delete_flavour`: `delete`, and angzarr-coordinator-grpc's `tls`, which no crate turns on); a build of every target has the features the dev-dependencies and defaults turn on (`delete`, and angzarr-embedded's `opentelemetry` by the host's default), so `lint` adds a plain pass (`scripts/plain-lint.sh`) linting the library of every crate with a `cfg(not(feature = "X"))` body outside its tests in a build where X is off, and failing on such a body it does not lint, and `test` adds one (`test-plain`, `scripts/plain-test.sh`) running the tests of every crate with a `cfg(not(feature = "X"))` test, those crates alone, and failing if one is built with X on (both find that code with `scripts/feature-off.sh`); the embedded crates' own tests dev-depend on themselves with `delete`, so `just plain-delete` (`scripts/plain-delete-check.sh`, a probe crate on their default features, run: `scripts/plain-delete-probe.rs.txt`) is what proves in the plain build that those three refuse and leave history intact, and that a handler declaring deletes is refused; `just router-no-grpc` (`scripts/router-no-grpc-check.sh`) proves angzarr-router's dependency graph free of tonic and the service stubs (R10); `just selftest` tests the gates; `just test-ignored` runs the `#[ignore]`d tests, weekly in CI (`ignored-tests.yml`), never in `check` or a hook; core's own recipes (per-crate justfiles) are the `core` module: `just core::check-shared-crates`.

- Hooks are lefthook's (`just hooks-install`, once per clone). Pre-commit: the
  local pins (cascade, repin, check), fmt of the staged files, secrets (gitleaks; a fake secret in a test ends its line with
  `gitleaks:allow`), clippy, deps, and tests of the staged files' crates
  alone (clippy type-checks their dependents; the push tests them). Pre-push checks the pins, runs the
  pushed commit's tests (left to `check` when it tests that very tree: one ref,
  its tree HEAD's, a clean working tree), then `just check`. Post-merge tests a
  fast-forward of the default branch to local work. No hook runs on a merge
  commit (the push after it tests it), and no hook runs mutation.
- **A failing gate is a finding: fix the cause. Never `--no-verify`, never weaken
  a gate, never raise a threshold.**
- Red tests may be committed only on a branch other than `main`, with a warning;
  `main` refuses them.
- Complexity: `cognitive_complexity`, `too_many_lines`, `excessive_nesting`
  (threshold 6) warn, and `just lint` denies warnings. Refactor into named
  helpers; never `#[allow]`, `#[expect]` or a raised threshold.
- `unwrap` and `expect` (and their `_err`) are denied in production code by `just lint` (`scripts/clippy.sh`, which says what that is); tests, contract suites, build scripts and crates described as `Test-only` keep them.
- `invisible_characters`, `unicode_not_nfc` and `non_ascii_literal` are denied:
  write a non-ASCII character as an escape (`"\u{e9}"`).
- Windows and macOS CI build and test only `portable_crates`
  (`angzarr-store-sqlite`). A change that makes another crate's build need a
  host feature is a CI change.

## Tests

Nothing is done until tests that execute prove it. Never write a blank `pass` test.

- **Tests live beside the code**: `foo.rs` includes `foo.test.rs` at its end with
  `#[cfg(test)] #[path = "foo.test.rs"] mod tests;`. No inline `mod tests {}`.
  Shared fixtures are `*.test.rs` too. Always say WHY a test exists (the failure
  mode or business rule). No `#[cfg(test)]` field in a non-test struct: a test
  seam is a production port the test implements, a production observer reports
  what a test would watch.
- **One integration-test binary per crate**, `tests/it/main.rs`, a `mod` per subject; a separate target only for `harness = false` or process isolation, its `[[test]]` saying why.
- Contract tests must break the build: `angzarr-ports` carries the conformance
  suite every store runs; the spec's features run under
  cucumber (`angzarr-router-conformance`, `angzarr-embedded-conformance`).
- The generator's end-to-end apps run in three places. `angzarr-build-buyin-app`,
  `-kinds-app` and `-surface-app` are test-only workspace members (in the
  `build` mutation group) on path dependencies: their tests run in
  `test-pkg`, the hooks and `check` against this tree. angzarr-build's
  `tests/local` apps (blackjack, bare, shapes, json, anchors) take
  angzarr-embedded at the pinned rev, as an application outside this
  repository does, and type-check or test what this tree generates; beside
  them, `tests/it/local.rs` generates the blackjack example whole, as
  `angzarr scaffold app` writes it, outside the tree, and builds its binary,
  main.rs included, at `ANGZARR_EMBEDDED_REV` and `ANGZARR_BUILD_REV`, and
  again with this repository's crates taken from this tree. All
  are `#[ignore]`d (weekly). angzarr-codegen's
  `test_the_generated_project_runs_its_tests_against_the_pinned_client`
  (`tests/it/python.rs`) generates the Python player project, installs
  angzarr-client at `CLIENT_PYTHON_REV` into the project's own uv
  environment and runs the project's tests (`tests/python_run`) there; it is
  `#[ignore]`d (weekly, uv and Python 3.11 set up by `ignored-tests.yml`).
- **Every embedded scenario is bound or tagged** (`tags.test.rs`): a divergence from
  the distributed design is a tag with its reason, never prose. Moving the spec is
  a new `rev` of `angzarr-project` in the root `Cargo.toml`, then bind or tag what is new.
- Gherkin describes what and why, never how: if the wording changes when the
  implementation changes, abstract it. Given is past state, When one action,
  Then a business outcome; no UI steps, conditionals or hard-coded data.
- **Mutation runs in CI only**: never run a mutation recipe locally (no
  `mutants-staged`, `mutants-push` or `mutants-all` by hand or by an agent).
  The full pass, `just mutants-all` (Cherenkov over every source file of every crate under
  crates/ and every tool under tools/; `MUTANTS_ONLY="crate ..."` for a few),
  runs **weekly in CI** (`.github/workflows/mutation.yml`, one job per group;
  every crate and tool must be in a group) and is what holds every crate to its threshold. Cherenkov is scoped by
  FILE (`-f` per file, never `--in-diff`, which mutated files outside its diff),
  per family with the family's `.cargo/mutants*.toml`; a run fails if a mutant is
  judged outside its files or the tree is changed beyond `target/`. The verdict:
  not-called and not-reached mutants count as missed, unsupported ones neither
  way (listed in `unsupported.txt`). A weekly survivor becomes a task row.
  Host `cargo mutants` outside `just` is **forbidden** (it must run in a scratch
  copy, never `--in-place` on your tree). Kill rate 90% (`angzarr-codegen` 100%).
  A survivor gets a test; an equivalent mutant gets an `exclude_re` in its
  family's `.cargo/mutants*.toml` matching that one mutant, with the reason, or
  `#[cfg_attr(test, mutants::skip)]` where the crate already depends on `mutants`.
  Never a lower threshold. Each family has its own config
  (`mutation_families` in the justfile).

## Errors, docs, wire

- **Errors are a key and args.** Every public error implements
  `coded_diagnostic::Diagnostic` (rust-support's `coded-diagnostic`): a stable kebab-case code written
  `code!("suffix")` (prefixed by the crate name), named args, and a `Display` that
  is the code and args, never English. A new variant needs a code and an en-US
  message in `locales/en-US/messages.ftl` using exactly its args. Codes are never
  reused. A third party's error text goes
  verbatim in the arg `ext_err_txt`; the outermost layer may adapt it to what carries or shows it. The
  catalog check holds the catalogs to the errors.
- **Docs and code state the current design only.** No "previously", "was X now Y",
  strikethroughs, dated decision notes, kept-for-reference sections, or comments
  about what code used to do. Version control holds history; a rejected
  alternative may stay only as rationale ("not X, because ...").
- Embedded diverges from the distributed system only where it must; prefer a change
  that removes a divergence, and record each remaining one as a tag.
- Messages are `.proto` files in `angzarr-project`, built with angzarr-build; no
  hand-written prost message but one, `angzarr_proto::Any`, which carries a
  message as the object it is and reads and writes by the generated `Any` inside
  it. Extension traits on generated code, not free functions. Use enum names, never integers.
- Prototype codebase: fix what you find or report it; propose before large changes.
  Priorities: understanding, then architectural correctness, then speed.

## Domain model (when touching coordinators, router or examples)

- Aggregates: commands in, events out, one domain, pure `guard`, `validate`,
  `compute`. Events are lean and past tense; stored as `Any`.
- Policies are stateless translators (events from A to facts or commands for B); they
  receive sequence numbers, never event books, and make no decisions. Use a
  **fact** (always accepted) between domains and a **command** only when the
  destination must be able to reject. Work across aggregates is
  an **integration aggregate**: an ordinary one, fed with facts, usually rooted at the correlation id; it never sends.
- Projectors turn events into outside output and never query. Aggregates may read
  outside systems and never write them.
- Reactors are event handlers that do I/O (decision 14.173): a verdict before each
  effect unless declared idempotent. Ingesters bring an outside feed in as facts,
  each with an aggregate root, keeping their own feed position.
- Names: `agg-{domain}`, `policy-{source}-{target}`, `projector-{source}-{feature}`,
  globally unique; one crate per component.

## Compare with established systems

Before proposing a default, or a mechanism of our own, look up how at least two of these treat the same question, in their
current documentation, never from memory. Say what they do, with the link, and whether ours is the same.

| System | Compare it for | Documentation |
|---|---|---|
| Akka (Persistence, Projections, SDK) | snapshots, one writer, catching up after a restart, rebuilding a view, timers, stopping | https://doc.akka.io |
| Axon Framework | dead letters that hold a stream, snapshots, changed event types, personal data | https://docs.axoniq.io |
| Marten, with Wolverine | a parked stream, limits on mass failure, rebuilding beside the old, outbox and inbox | https://martendb.io, https://wolverinefx.net |
| KurrentDB | expected sequence, repeated appends, subscriptions | https://docs.kurrent.io |
| NServiceBus | retries, sagas and their timeouts, outbox | https://docs.particular.net/nservicebus |
| Temporal | outside effects: time limits, heartbeats, idempotency keys, timers | https://docs.temporal.io |
| Dapr | a sidecar beside the logic: its answers, its stop | https://docs.dapr.io |
| Cloudstate (archived) | a gRPC protocol between runtime and logic | https://github.com/cloudstateio/cloudstate |

- **A deliberate difference** gets a row in the Decisions table of its design: what we chose, what they do, why, and the cost.
  One without a reason is a finding: report it.
- **Licence:** ideas are free, code is not. Never copy code from Akka, KurrentDB, NServiceBus or Axon's commercial modules.
  Apache Pekko is the fork of Akka under Apache-2.0. For any other, read its licence file first.
- Search only for the public system: no name, code or detail of ours in a search or request.

## Commits and releases

Conventional Commits. One workspace version (`VERSION`), one tag `vMAJOR.MINOR.PATCH`
for the whole tree; `proto/vX.Y.Z` publishes the protos to buf; `client/go/vX.Y.Z`
is the Go client's. No per-crate tags (nothing is published to crates.io; consumers
pin this repository by full commit hash).

## LID
- Mode: Full
- Version: 1.5.0

## Linked-Intent Development (MANDATORY)

**Consult the `linked-intent-dev` skill for ALL code changes**, bug fixes included. Intent flows one way:
high-level design, part designs, rules, scenarios and failing tests, code. The owner approves at each stop; anything
that reads two ways goes back to the owner.

- **Requirements are Gherkin rules, not EARS**: one `Rule:` with an ID is one requirement, and code cites it with
  `// @spec BUS-ORDER-001`. `docs/gherkin-rules.md` says how, and which three stops apply. Read it before the skill.
- Project intent goes into these documents, never only into an agent's memory.

| What you need | Where to look |
|---|---|
| High-level design | `docs/high-level-design.md` |
| Design of each part | `docs/intent/<part>/<part>-design.md` |
| Rules and their scenarios | `features/` of `angzarr-project` |
