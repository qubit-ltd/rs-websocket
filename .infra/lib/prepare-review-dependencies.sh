#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
# Without a Cargo manifest the shared helper prepares and verifies exact pins.
# Keep the temporary root beside the project so relative checkouts stay valid.
layout=$(mktemp -d "$(dirname "$project_root")/.websocket-review-dependencies.XXXXXX")
trap 'rm -rf -- "$layout"' EXIT
mkdir -p "$layout/.infra/ci"
cp "$project_root/.infra/ci/pinned-review-dependencies.tsv" \
    "$layout/.infra/ci/local-path-dependencies.tsv"
RS_INFRA_PROJECT_ROOT="$layout" "$project_root/.infra/bin/prepare-local-path-dependencies.sh" "$@"
