#!/usr/bin/env bash
# Self-test of .claude/hooks/format.sh, which formats what Claude Code's tools change. One
# that does nothing is not noticed until the commit; one that formats a golden, another
# program's file or a file nobody touched changes work behind its author's back.
#
# Over a throwaway repository with two trees: a file edited is formatted, by its crate's
# edition; a golden, a file that does not parse, one of no crate and one of another repository
# stay; after a command, only what it changed is formatted, in a tree that it names too.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL claude-format.selftest: $*" >&2; exit 1; }
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null

ugly='fn  a( ){ }'
ws=$tmp/ws
mkdir -p "$ws/.claude/hooks" "$ws/crates/a/src" "$ws/crates/a/tests/golden"
cp "$root/.claude/hooks/format.sh" "$ws/.claude/hooks/"
printf '[package]\nname = "a"\nedition = "2024"\n' > "$ws/crates/a/Cargo.toml"
echo 'fn a() {}' > "$ws/crates/a/src/lib.rs"
git -C "$ws" init -q
git -C "$ws" add .
git -C "$ws" -c user.name=t -c user.email=t@t commit -qm t
git -C "$ws" worktree add -q "$tmp/other tree" -b other
git -C "$ws" worktree add -q "$tmp/tree" -b tree

hook() { "$ws/.claude/hooks/format.sh" || fail "it failed the tool"; }
edit() { jq -n --arg f "$1" '{tool_name: "Edit", tool_input: {file_path: $f}}' | hook; }
bash_ran() { jq -n --arg c "$1" --arg d "$2" '{tool_name: "Bash", tool_input: {command: $c}, cwd: $d, duration_ms: 1000}' | hook; }
formatted() { [ "$(cat "$1")" = 'fn a() {}' ]; }

lib=$ws/crates/a/src/lib.rs
echo "$ugly" > "$lib"; edit "$lib"
formatted "$lib" || fail "an edited file is not formatted"

echo 'async fn a(){let gen = 1;}' > "$lib"; edit "$lib"
grep -q 'let gen' "$lib" || fail "what does not parse in the crate's edition was rewritten"

echo 'fn a( {' > "$lib"; edit "$lib"
[ "$(cat "$lib")" = 'fn a( {' ] || fail "a file that does not parse was changed"

echo "$ugly" > "$ws/crates/a/tests/golden/g.rs"; edit "$ws/crates/a/tests/golden/g.rs"
[ "$(cat "$ws/crates/a/tests/golden/g.rs")" = "$ugly" ] || fail "a golden was formatted"

echo "$ugly" > "$tmp/alone.rs"; edit "$tmp/alone.rs"
[ "$(cat "$tmp/alone.rs")" = "$ugly" ] || fail "a file of no crate was formatted"

# After a command: what it changed; not what was changed long before it.
echo "$ugly" > "$lib"
echo "$ugly" > "$ws/crates/a/src/old.rs"; touch -d '1 hour ago' "$ws/crates/a/src/old.rs"
bash_ran 'sed -i s/x/y/ crates/a/src/lib.rs' "$ws"
formatted "$lib" || fail "a file that a command changed is not formatted"
[ "$(cat "$ws/crates/a/src/old.rs")" = "$ugly" ] || fail "a file that the command did not touch was formatted"

# In a tree that the command names, and in no other.
echo "$ugly" > "$tmp/tree/crates/a/src/lib.rs"; echo "$ugly" > "$tmp/other tree/crates/a/src/lib.rs"
bash_ran "cd $tmp/tree && ./change" "$ws"
formatted "$tmp/tree/crates/a/src/lib.rs" || fail "a tree that the command names is not looked at"
formatted "$tmp/other tree/crates/a/src/lib.rs" && fail "a tree that nobody named was formatted"

# Another repository keeps its own rules.
mkdir -p "$tmp/foreign/src"; git -C "$tmp/foreign" init -q
cp "$ws/crates/a/Cargo.toml" "$tmp/foreign/"; echo "$ugly" > "$tmp/foreign/src/lib.rs"
bash_ran "cd $tmp/foreign && ./change" "$ws"
[ "$(cat "$tmp/foreign/src/lib.rs")" = "$ugly" ] || fail "a command formatted another repository's file"

grep -q 'format.sh' "$root/.claude/settings.json" || fail ".claude/settings.json does not run it"
echo "ok   claude-format.selftest"
