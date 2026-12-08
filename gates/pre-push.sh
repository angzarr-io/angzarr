#!/usr/bin/env bash
# The pre-push gate beyond the pushed commit's tests (gates/lefthook.yml's
# `tests`): `just check` over the working tree. No hook runs mutation; the
# weekly CI pass (`just mutants-all`, .github/workflows/mutation.yml) holds
# every crate to its kill-rate threshold, and `mutants-push` and
# `mutants-staged` judge a change by hand.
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
