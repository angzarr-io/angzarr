# The `core` module of the root justfile (`just core::<recipe>`): the
# shared crates (SHARED_CRATES), each checked by its own justfile on the
# host. `just core::check-shared-crates` is core-ci's gate, and build,
# fmt-check, lint and test run one of its steps across every crate; the
# hooks and every other gate are the root justfile's (gates/gates.just),
# and a recipe here that is a gate calls the root's. The rest drives the
# toolchain images under build/images and editor tooling.

set shell := ["bash", "-c"]

TOP := `git rev-parse --show-toplevel`
REGISTRY := "ghcr.io/angzarr-io"
# Container runtime: docker (rootless or rootful). Empty when running inside
# a container where we don't need nested containers.
CONTAINER_CMD := `command -v docker 2>/dev/null || echo ""`
# `-u $(id -u):$(id -g)` is the right idiom for ROOTFUL docker (forces files
# created in bind mounts to have the host user's UID instead of root). With
# ROOTLESS docker it is the WRONG idiom: the rootless daemon already maps
# container root -> host UID via the user namespace, so passing -u remaps the
# container process onto a SUBUID (host UID 100000+offset) that doesn't own
# any of the host files, breaking bind-mount writes. Detect rootless via the
# daemon's `SecurityOptions` and conditionally skip -u.
CONTAINER_USER_ARG := if `docker info 2>/dev/null | grep -q rootless && echo yes || echo no` == "yes" { "" } else { "-u $(id -u):$(id -g)" }
CONTAINER_RUN := CONTAINER_CMD + " run --rm " + CONTAINER_USER_ARG

# NOTE: Client libraries and examples have been extracted to separate repos:
#   - angzarr-client-{lang}: Client libraries (pip install angzarr-client, etc.)
#   - angzarr-examples-{lang}: Example implementations (poker domain)
# See: https://github.com/angzarr-io/

mod images "../build/images/justfile"

default:
    @just --list

# === Formatting ===

# Run command in language-specific CI image
[private]
_lang-container LANG +ARGS:
    #!/usr/bin/env bash
    if [ "${DEVCONTAINER:-}" = "true" ]; then
        {{ARGS}}
    else
        {{CONTAINER_RUN}} --network=host \
            -v "{{TOP}}:/workspace:Z" \
            -w /workspace \
            {{REGISTRY}}/angzarr-{{LANG}}:latest \
            {{ARGS}}
    fi

# Format Python scripts (core repo only - client/examples now in separate repos)
fmt-python:
    just _lang-container python black scripts/
    just _lang-container python ruff check --fix --select I scripts/

# === Shared crates: build, lint, test ===
# The four proto crates are the spec's four packages (decisions 14.64 and
# 14.78): angzarr-proto core's messages (prost only, wasm32),
# angzarr-proto-component the component contract's messages and its
# services' tonic stubs, and one crate per transport.
# Moved from angzarr-project's rust/. They run on the host, not in a
# toolchain container: protoc, the wasm32-unknown-unknown target,
# wasm-bindgen-test-runner (`just -f crates/angzarr-ports/justfile tools`)
# and node. build.rs reads the protos from the angzarr-project cargo package.

# Every shared crate, in dependency order. Each has a justfile with check,
# fmt, fmt-check, build, lint and test (crates/<crate>/justfile).
SHARED_CRATES := "angzarr-proto angzarr-proto-component angzarr-proto-transport-embedded angzarr-proto-transport-distributed angzarr-ports angzarr-bus angzarr-coordinator-base angzarr-reads angzarr-coordinator angzarr-coordinator-grpc angzarr-yaml angzarr-store-transfer"

# Run one recipe of every shared crate's justfile, stopping at the first
# that fails.
[private]
_each-crate recipe:
    #!/usr/bin/env bash
    set -euo pipefail
    for crate in {{SHARED_CRATES}}; do
        just -f '{{TOP}}/crates/'"$crate"'/justfile' '{{recipe}}'
    done

# Build every shared crate, its test support too
build: (_each-crate "build")

# Format every shared crate
fmt: (_each-crate "fmt")

# Check every shared crate's formatting
fmt-check: (_each-crate "fmt-check")

# Lint every shared crate, warnings denied
lint: (_each-crate "lint")

# Test every shared crate, angzarr-ports' wasm tests too
test: (_each-crate "tests")

# What may enter the dependency graph: licences, sources, advisories
# (deny.toml, every feature): the root's `lint-deps`.
lint-deps:
    just --justfile '{{TOP}}/justfile' lint-deps

# Remove build artifacts
clean:
    cargo clean

# Every check of the shared crates: fmt-check, build, lint, test, wasm, and
# angzarr-ports' wasm-test.
# Each crate's lint denies warnings, so the complexity lints the crates
# inherit from the root Cargo.toml's [workspace.lints] (threshold in the
# root clippy.toml) are a gate here as in the root's `lint`.
check-shared-crates: (_each-crate "check")

# Mutation-test a shared crate, judged by MIN, its kill-rate threshold in
# percent, each mutant's tests given TIMEOUT seconds: the whole crate, or
# with PATCH only the lines that diff changes (paths relative to the
# workspace root, a/ and b/ prefixes; this tree's lines on the b side). OUT
# is relative to the crate's directory. Each shared crate's justfile calls
# this (`mutation-test`, `mutation-diff`). cargo-mutants copies the
# workspace to a scratch directory under TMPDIR and mutates the copy (never
# --in-place), so no mutated source reaches this tree; no git hook runs it.
# The verdict is the root justfile's, `_mutants-verdict`, every mutation
# gate's, with MIN the one tier (`crates/<crate>=MIN`): exit 4 when the
# tests fail unmutated, and a failure when it found mutants and tested
# fewer, or judged none (every one unviable).
# --no-config: a shared crate's run is configured here and by its justfile,
# never by a mutants.toml.
[positional-arguments]
shared-mutation crate min timeout out patch="":
    #!/usr/bin/env bash
    set -euo pipefail
    crate=$1 min=$2 timeout=$3 out=$4 patch=${5:-}
    cd '{{TOP}}/crates/'"$crate"
    if ! cargo mutants --version >/dev/null 2>&1; then
        echo "FAIL mutation: cargo-mutants is not installed; the gate cannot pass by not running." >&2
        echo "Install it: cargo install cargo-mutants --locked" >&2
        exit 1
    fi
    scope=()
    [ -n "$patch" ] && scope=(--in-diff "$(realpath "$patch")")
    out=$(realpath -m "$out")
    rm -rf "$out"
    mkdir -p "$out"
    rc=0
    cargo mutants --no-config --package "$crate" "${scope[@]}" --all-features --timeout "$timeout" --output "$out" --colors never \
        > "$out/cargo-mutants.log" 2>&1 || rc=$?
    verdict=0
    just --justfile '{{TOP}}/justfile' _mutants-verdict shared-mutation "$out" "$rc" "crates/$crate=$min" || verdict=$?
    if [ "$verdict" -ne 0 ]; then
        echo "FAIL mutation: $crate (log: $out/cargo-mutants.log; verdict: $out/verdict.txt)" >&2
        exit "$verdict"
    fi
    echo "ok   mutation: $crate, threshold $min%"

# === Claude Code LSP Setup ===

# Check LSP configuration and server availability
lsp-check:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== LSP Configuration Check ==="

    # Check config file
    CONFIG="{{TOP}}/.claude/.lsp.json"
    if [ -f "$CONFIG" ]; then
        echo "✓ Config found: $CONFIG"
        echo "  Contents:"
        cat "$CONFIG" | sed 's/^/    /'
    else
        echo "✗ Config not found: $CONFIG"
        echo "  Create .claude/.lsp.json with your LSP server configuration"
        exit 1
    fi
    echo ""

    # Check rust-analyzer
    echo "=== Language Server Binaries ==="
    if command -v rust-analyzer &>/dev/null; then
        echo "✓ rust-analyzer: $(which rust-analyzer)"
        echo "  Version: $(rust-analyzer --version)"
    else
        echo "✗ rust-analyzer not found in PATH"
    fi

    if command -v pyright &>/dev/null; then
        echo "✓ pyright: $(which pyright)"
    fi

    if command -v gopls &>/dev/null; then
        echo "✓ gopls: $(which gopls)"
    fi

    if command -v clangd &>/dev/null; then
        echo "✓ clangd: $(which clangd)"
    fi

    echo ""
    echo "=== Next Steps ==="
    echo "LSP servers auto-start when Claude Code reads the config."
    echo "If LSP isn't working, restart your Claude Code session:"
    echo "  1. Exit Claude Code (Ctrl+C or /exit)"
    echo "  2. Re-run 'claude' in this directory"
    echo ""
    echo "The .claude/.lsp.json config will be detected on startup."

# Install all supported language servers and Claude Code plugins
lsp-all: lsp-rust lsp-python lsp-go lsp-cpp lsp-java lsp-csharp
    @echo "All language servers and Claude Code plugins installed"

# Install Rust language server (rust-analyzer) and plugin
lsp-rust:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing rust-analyzer ==="
    if command -v rustup &>/dev/null; then
        rustup component add rust-analyzer
    else
        echo "rustup not found, trying cargo install..."
        cargo install rust-analyzer
    fi
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace rust-analyzer-lsp || \
        echo "Plugin may already be installed or claude CLI not available"

# Install Python language server (pyright) and plugin
lsp-python:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing pyright ==="
    if command -v npm &>/dev/null; then
        npm install -g pyright
    elif command -v pip &>/dev/null; then
        pip install pyright
    else
        echo "Error: npm or pip required to install pyright" >&2
        exit 1
    fi
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace pyright-lsp || \
        echo "Plugin may already be installed or claude CLI not available"

# Install Go language server (gopls) and plugin
lsp-go:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing gopls ==="
    go install golang.org/x/tools/gopls@latest
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace gopls-lsp || \
        echo "Plugin may already be installed or claude CLI not available"

# Install C/C++ language server (clangd) and plugin
lsp-cpp:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing clangd ==="
    if command -v apt &>/dev/null; then
        sudo apt install -y clangd
    elif command -v brew &>/dev/null; then
        brew install llvm
    elif command -v dnf &>/dev/null; then
        sudo dnf install -y clang-tools-extra
    elif command -v pacman &>/dev/null; then
        sudo pacman -S clang
    else
        echo "Error: Could not detect package manager. Install clangd manually." >&2
        exit 1
    fi
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace clangd-lsp || \
        echo "Plugin may already be installed or claude CLI not available"

# Install Java language server (jdtls) and plugin
lsp-java:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing jdtls ==="
    if command -v brew &>/dev/null; then
        brew install jdtls
    elif command -v apt &>/dev/null; then
        # jdtls not in apt; guide user to manual install
        echo "jdtls not available via apt. Install manually from:"
        echo "https://download.eclipse.org/jdtls/snapshots/"
        echo "Or use VS Code's Java extension which bundles jdtls"
    else
        echo "Install jdtls manually from: https://download.eclipse.org/jdtls/snapshots/"
    fi
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace jdtls-lsp || \
        echo "Plugin may already be installed or claude CLI not available"

# Install C# language server (csharp-ls) and plugin
lsp-csharp:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "=== Installing csharp-ls ==="
    dotnet tool install --global csharp-ls || \
        dotnet tool update --global csharp-ls
    echo "=== Installing Claude Code plugin ==="
    claude mcp add-from-claude-marketplace csharp-lsp || \
        echo "Plugin may already be installed or claude CLI not available"
