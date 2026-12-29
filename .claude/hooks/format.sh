#!/usr/bin/env bash
# Claude Code's hook: format the Rust files that a turn changed, once it ends. Not after each
# tool: the text of the next edit would then no longer be what was read.
# Reads the hook's JSON from stdin. After a tool (PostToolUse) it notes what that changed, and
# touches nothing: the file that Edit or Write names; for Bash, each Rust file changed since the
# command began, in the working directory's tree and in every tree of this repository that the
# command names by an absolute path. As the turn ends (Stop, SubagentStop) the files noted are
# formatted. Each agent has a list of its own, so one that ends formats nothing that another is
# still writing. The lists are in the repository's git directory.
#
# The pre-commit step `just fmt-staged` is what holds the format; this only brings it
# forward, so it never fails anything: a file that does not parse yet stays as it is.
# As there, each file goes through stdin, so rustfmt does not follow its `mod` lines
# into files that nobody changed, and the generator's goldens are left alone.
set -uo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars 2>/dev/null)
input=$(cat)
get() { jq -r "$1 // empty" <<< "$input" 2>/dev/null; }

format() {
    local file=$1 dir edition='' new
    case $file in
        */tests/golden/* | */target/*) return ;;
        *.rs) [ -f "$file" ] && [ ! -L "$file" ] || return ;;
        *) return ;;
    esac
    dir=$(dirname "$file")
    while [ -z "$edition" ] && [ "$dir" != / ] && [ "$dir" != . ]; do
        [ -f "$dir/Cargo.toml" ] && edition=$(sed -n 's/^edition *= *"\([0-9]*\)".*/\1/p' "$dir/Cargo.toml" | head -1)
        dir=$(dirname "$dir")
    done
    [ -n "$edition" ] || return
    new=$(mktemp) || return
    # Written only where it differs: an unchanged file keeps its time, and nothing is rebuilt.
    if rustfmt --edition "$edition" --emit stdout < "$file" > "$new" 2>/dev/null && [ -s "$new" ] && ! cmp -s "$new" "$file"; then
        cat "$new" > "$file"
    fi
    rm -f "$new"
}

# The repository that `$1` is in, if it is a tree of this one.
ours() {
    [ "$(git -C "$1" rev-parse --path-format=absolute --git-common-dir 2>/dev/null)" = "$common" ] \
        && git -C "$1" rev-parse --show-toplevel
}

common=$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --path-format=absolute --git-common-dir) || exit 0
lists=$common/claude-format
list=$lists/$(get '"\(.session_id)-\(.agent_id // "main")"' | tr -cd 'A-Za-z0-9_-')

case $(get .hook_event_name) in
    Stop | SubagentStop)
        # Taken away first: what is noted from here on belongs to the next turn.
        mv "$list" "$list.now" 2>/dev/null || exit 0
        sort -u "$list.now" | while IFS= read -r file; do format "$file"; done
        rm -f "$list.now"
        exit 0
        ;;
esac

mkdir -p "$lists"
if [ "$(get .tool_name)" != Bash ]; then
    get '.tool_response.filePath // .tool_input.file_path' | grep '\.rs$' >> "$list"
    exit 0
fi

took=$(get .duration_ms)
since=$(($(date +%s) - ${took:-60000} / 1000 - 2))
{
    get .cwd
    get .tool_input.command | grep -oE '/[A-Za-z0-9._/-]+'
} | sort -u | while read -r path; do
    [ -d "$path" ] || path=$(dirname "$path")
    [ -d "$path" ] && ours "$path"
done | sort -u | while read -r tree; do
    git -C "$tree" ls-files -z --modified --others --exclude-standard --deduplicate -- '*.rs' \
        | while IFS= read -r -d '' file; do
            [ "$(stat -c %Y "$tree/$file" 2>/dev/null || echo 0)" -ge "$since" ] && printf '%s\n' "$tree/$file"
        done
done >> "$list"
exit 0
