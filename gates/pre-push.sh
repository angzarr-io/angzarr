#!/usr/bin/env bash
# The pre-push gate beyond the pushed commit's tests (gates/lefthook.yml's
# `tests`): `just check` over the working tree. When the pushed commit's tree
# is the clean working tree's, `push-check` leaves its tests to this
# (gates/push-covered.sh), and check's `test` is their one run. No hook runs mutation; the
# weekly CI pass (`just mutants-all`, .github/workflows/mutation.yml) holds
# every crate to its kill-rate threshold; `mutants-push` and
# `mutants-staged` are for the owner's own use.
#
#     gates/pre-push.sh <remote> [files]
#
# lefthook gives the remote's name as $1 and a `{files}` argument that only
# keeps it from skipping the command (gates/lefthook.yml's `tests` says why);
# both are ignored.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
exec ${PRE_PUSH_JUST:-just} check
