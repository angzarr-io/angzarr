# Changing the gates

These gates are this repository's own. Nothing here reaches another repository
that has gates like them, nor anything there this one: carry a fix across by hand
when more than one needs it.

## A new hook needs `lefthook install`

lefthook installs a hook only for the hooks its config names when it is run,
and does not notice new ones in an `extends` file. After a change to
`gates/lefthook.yml` that names a hook not installed yet, each clone runs,
once:

```sh
lefthook install          # or: just hooks-install
```

## Red tests on branches

The gates allow a commit with failing tests on any branch but the default
one (warned `RED  tests: ... cannot merge into <default> until they pass`),
refuse it on the default branch, and keep red tests out of it with two
hooks: pre-push (a push to the remote's default branch runs the whole
workspace's tests on the pushed commit, a merge commit included) and
post-merge (a fast-forward of the default branch to
local work, which no hook can refuse, is tested just after and the way back
named). With a remote, record its default branch (`git remote set-head
origin --auto`): without origin/HEAD the default branch is the first of
init.defaultBranch, main and master that is a branch.

## The mutation verdict is a recipe

The verdict is the private recipe
`_mutants-verdict <gate> <out> <rc> [thresholds]` in `gates.just`, inline jq
over cargo-mutants' `outcomes.json` (`outcomes[]` and `total_mutants`) and its exit code, with no
log read. It also fails a run that found mutants
and judged none of them at all (every one unviable:
the whole run's rule, so a tier all unviable beside one that judged passes,
its row saying "none judged"). The mutation recipes pass no feature to
cargo mutants: a crate whose tests need a feature of its own turns it on
through a dev-dependency on itself
(`<crate> = { path = ".", features = ["<feature>"] }`). Its self-test is
`gates/selftest/mutants-verdict.selftest.sh`, in `just selftest`.
