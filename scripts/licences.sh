#!/usr/bin/env bash
# The per-crate licence table: licences.tsv is the one source, and every crate
# is Apache-2.0 OR BSD-3-Clause. `apply` writes each crate's Cargo `license`,
# its LICENSE-APACHE and LICENSE-BSD, and the README's crate table from it;
# `check` (the lint gate runs it) fails where any of them disagrees with the
# table, where a LICENSE-* file other than those two sits beside a crate, or
# where a workspace crate is missing from the table.
#   scripts/licences.sh apply | check
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-check}
SPDX='Apache-2.0 OR BSD-3-Clause'
FILES='LICENSE-APACHE LICENSE-BSD'
fail=0
bad() { echo "FAIL licences: $*" >&2; fail=1; }
dir_of() { if [ "$1" = archlint ]; then echo tools/archlint; else echo "crates/$1"; fi; }
rows() { grep -v '^#' licences.tsv | grep -v '^$'; }
members() { cargo metadata -q --no-deps --format-version 1; }
M=$(members)

if [ "$mode" = apply ]; then
  mkdir -p target
  while IFS=$'\t' read -r crate _; do
    d=$(dir_of "$crate")
    S=$SPDX perl -0pi -e 's/^license(?:\.workspace)?\s*=\s*(?:true|"[^"]*")\s*$/license = "$ENV{S}"/m' "$d/Cargo.toml"
    grep -q '^license = ' "$d/Cargo.toml" || bad "$crate has no license line to set"
    rm -f "$d"/LICENSE-*
    for f in $FILES; do cp "$f" "$d/$f"; done
  done < <(rows)
  # no inherited licence: a new crate states its own
  perl -0pi -e 's/^(\[workspace\.package\]\n)license = "[^"]*"\n/$1/m' Cargo.toml
  # README table between markers, then one blank line: a second run leaves
  # the README byte-identical
  {
    echo '<!-- BEGIN licences.sh (generated from licences.tsv) -->'
    echo '| Crate | What it is |'
    echo '|-------|------------|'
    while IFS=$'\t' read -r crate what; do
      echo "| \`$crate\` | $what |"
    done < <(rows)
    echo '<!-- END licences.sh -->'
  } > target/.readme-table
  perl -0pi -e 'BEGIN{local $/; open F,"<target/.readme-table"; $x=<F>; close F; $x =~ s/\n\z//} s/<!-- BEGIN licences\.sh.*?<!-- END licences\.sh -->\n*/$x\n\n/s' README.md
  M=$(members)
fi

# ---- check ------------------------------------------------------------------
diff <(jq -r '.packages[].name' <<<"$M" | sort) <(rows | cut -f1 | sort) >/dev/null \
  || bad "workspace members and licences.tsv differ: $(diff <(jq -r '.packages[].name' <<<"$M" | sort) <(rows | cut -f1 | sort) | tr '\n' ' ')"
while IFS=$'\t' read -r crate what; do
  d=$(dir_of "$crate")
  got=$(jq -r --arg n "$crate" '.packages[] | select(.name == $n) | .license // "none"' <<<"$M")
  [ "$got" = "$SPDX" ] || bad "$crate: Cargo license is '$got', the table says '$SPDX'"
  for f in $FILES; do
    { [ -f "$d/$f" ] && cmp -s "$f" "$d/$f"; } || bad "$crate: $d/$f missing or differs from the root's"
  done
  for f in "$d"/LICENSE-*; do
    [ -e "$f" ] || continue
    [[ " $FILES " == *" ${f##*/} "* ]] || bad "$crate: $f must not be there"
  done
  grep -qxF "| \`$crate\` | $what |" README.md || bad "$crate: README table row missing or differs"
done < <(rows)
[ "$fail" = 0 ] && echo "ok   licences ($(rows | wc -l) crates: Cargo, LICENSE files, README)"
exit "$fail"
