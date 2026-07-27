#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="${1:-$(cd "$here/../.." && pwd)}"
graph="$(mktemp "${TMPDIR:-/tmp}/pgba-flowmap.XXXXXX.json")"
trap 'rm -f "$graph"' EXIT

go run "$here/extract.go" "$root" >"$graph"
python3 "$here/generate.py" "$root" "$graph" "$here/descriptions.json"
