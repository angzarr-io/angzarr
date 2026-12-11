# Resume: where angzarr's work stands (2026-12-11)

Main is `da4a13c`; spec (angzarr-project) main is `2715504`. Rulings are in
`~/workspace/worktrees/angzarr-research/review-rulings-2026-12-09.md` and `-2026-12-11.md`.
Run report: `~/workspace/worktrees/angzarr-logs/unattended-20261209.md`. Host guide sent to
ctxloom: `~/workspace/worktrees/angzarr-logs/ctxloom-host-guide.md` (addenda 1 and 2 cover
main up to `da4a13c`).

## Built, green, NOT yet on main (land each: merge origin/main, `just check`, push)

| Branch (worktree `~/workspace/worktrees/angzarr--<x>`) | Task | What |
|---|---|---|
| `fix/sidecar-upcast` (`f767c86`) | hungry-employee | `Kernel::load` and a call's state read through a sidecar upcaster. Not done, as each needs a contract change: async replay fixtures, `Registry::check` over a sidecar (needs a spec rpc), async `Stream::replay`. |
| `fix/old-ledger-error` (`230649c`) | countable-hacksaw | `StoreError::MigrationChanged` gains `name`; the message names the export/import crossing. Breaking (`!`). |
| `feat/pm-projector-crates` (4 commits) | outright-swimming | Process managers and projectors in their own crates over references (existing `domain` option, no new contract). Fixture `angzarr-build-reactors*-app`. Generated output changes, so `ANGZARR_*_REV` move after it lands. |

After landing: move `ANGZARR_EMBEDDED_REV` / `ANGZARR_BUILD_REV` and the local apps' pins
(`crates/angzarr-codegen/src/app.rs`, `crates/angzarr-build/tests/local/*/Cargo.toml`, app
goldens via `ANGZARR_BLESS=1 cargo test -p angzarr-codegen --test app`), run `just test-ignored`,
push, then tell ctxloom (orchestrator session `wobbling-rare-roundness`) the rev.

## New, not started

- **creamlike-omission** (filed by ctxloom): at 82f01b8, `angzarr_store_transfer::export`
  refuses any store with a purged stream: `angzarr.ports.v1.StreamClosed` has no descriptor,
  so the export fails with `angzarr-store-transfer-unresolved-type`. Our schema-1 fixture hid
  this by adding a tombstone descriptor by hand. The fix must work on the OLD side, at a rev
  whose migration ledger still matches old stores (e.g. a branch off 82f01b8, or an export
  that takes the tombstone descriptor from the caller). This needs an owner decision on
  where the old-side fix lives.

## Waiting on the owner: gloomy-widget (components as isolated tasks)

The plan is `~/workspace/worktrees/angzarr-research/gloomy-widget-plan.md` (slices S0 to S7,
plus the order across gloomy-widget, crested-wrongness, unsent-transfer and
hydrated-fiftieth). Its open questions were being put to the owner when the session paused.
The main ones:
- Q5: does Handle still wait for the policies it sets off? Recommended: no, it answers its
  own stream, which retires `divergence_in_process_chain` and breaks `Handled` and `Failure`
  for ctxloom.
- Q1: the task is the coordinator tier (recommended) or the component tier.
- Q2: a process manager's entry point: a new `ProcessManagerCoordinatorService.Execute`
  (recommended), reuse the policy's Execute, or bus-only.
- Q3: wasm Send: a MaybeSend twin trait (recommended), or require Send.
- Coordinator calls already in the plan: a new reason key for a full inbox; IoC means the
  host supplies `Wait` (Q7); extend archlint (Q9); fold the crested-wrongness remainder into
  S4/S5 (Q10).

## Other open items

- Python generator: the refusal callback still returns one fact, and process managers are
  refused. This needs the Python client repo.
- Spec branches `feat/spec-rulings-2026-12-09`, `feat/policy-wiring-decision`,
  `feat/tombstone-proto` and `feat/message-package` are all on the spec repo's origin main.
  Fast-forward the primary angzarr-project checkout, then `git branch -d` them.
- cargo local-pins (alpha) problems, as reported in the run report: `clear` rejects `-y`;
  `clear` leaves the config include and the `.gitignore` line behind; picking a checkout
  fails when there are several.
- Rules in force: no mutation testing outside CI; pre-release (no migrations or shims);
  ctxloom files bugs in this repo's task log and pauses that part of its port.
