#!/bin/sh
# The machine's jobserver, steve: a GNU make jobserver at /dev/steve
# (STEVE_JOBSERVER names another path; the self-test's seam). Two uses:
#
#   jobserver.sh            prints the MAKEFLAGS every gate runs under
#                           (gates.just's `export MAKEFLAGS`), so cargo, rustc,
#                           cargo-mutants and Cherenkov's builds, which speak
#                           the protocol, claim their job tokens from steve:
#     - the caller's MAKEFLAGS already names a jobserver: printed unchanged
#       (a nested `just` keeps its parent's);
#     - steve is there (a writable FIFO or character device): the caller's
#       flags with `--jobserver-auth=fifo:<path>` added;
#     - else (no steve: CI, macOS, Windows): the caller's MAKEFLAGS unchanged.
#
#   jobserver.sh CMD ARG... runs a test run, which claims no token itself (a
#                           nextest run, a harness-less target's or the doc
#                           tests' `cargo test`), under `stevie`, which holds
#                           ONE token while it runs; with no steve it runs CMD
#                           as it is. CMD's exit code is the script's. It bounds
#                           how many such runs go at once, not each one's own
#                           parallelism: no test-thread cap.
#
# Self-test: gates/selftest/jobserver.selftest.sh (`just selftest`).
dev=${STEVE_JOBSERVER:-/dev/steve}
steve_here() { { [ -p "$dev" ] || [ -c "$dev" ]; } && [ -w "$dev" ]; }

if [ "$#" -gt 0 ]; then
    if steve_here; then
        if command -v stevie >/dev/null 2>&1; then
            exec stevie --jobserver "$dev" "$@"
        fi
        echo "note jobserver: $dev is there but stevie is not on PATH; $1 runs without a token" >&2
    fi
    exec "$@"
fi

flags=${MAKEFLAGS-}
case " $flags " in
    *" --jobserver-auth="* | *" --jobserver-fds="*) printf '%s' "$flags"; exit 0 ;;
esac
if steve_here; then
    printf '%s' "${flags:+$flags }--jobserver-auth=fifo:$dev"
else
    printf '%s' "$flags"
fi
