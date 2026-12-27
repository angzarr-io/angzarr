#!/bin/sh
# The tools' versions, `NAME=value` a line, as .devcontainer/Containerfile
# pins them (each `ARG <TOOL>_VERSION` or `_REV`): how a workflow whose job
# runs outside the image names the same ones, by
# `scripts/tool-versions.sh >> "$GITHUB_ENV"`.
set -eu
grep -E '^ARG [A-Z_]+_(VERSION|REV)=' "$(dirname "$0")/../.devcontainer/Containerfile" | cut -d' ' -f2-
