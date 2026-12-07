#!/bin/sh
# Fails when a file mentions the terms the project does not reference in comments,
# docstrings, or docs (see Claude.md). benchmarks/ may compare against other engines, and
# notes/ is not checked. Only files git tracks, or would track (not ignored), are scanned,
# so build output, dependency directories, and local tool state are skipped.
set -eu

cd "$(dirname "$0")/.."

PATTERN='spark|pyspark|graphx'

# Excluded files: this script, and the rule files that name the forbidden terms.
files=$(git ls-files --cached --others --exclude-standard \
    | grep -v -E '^(benchmarks|notes)/' \
    | grep -v -E '(^|/)(check_no_forbidden_terms\.sh|Claude\.md|CLAUDE\.md|AGENTS\.md|Cargo\.lock|package-lock\.json)$' \
    || true)

if [ -z "$files" ]; then
    echo "no files to check"
    exit 0
fi

# -I skips binary files; a deleted-but-tracked path is ignored with -s.
if hits=$(printf '%s\n' "$files" | xargs grep -I -s -n -i -E "$PATTERN"); then
    printf '%s\n' "$hits"
    echo "error: forbidden terms found; reword the lines above (benchmarks/ and notes/ are exempt)" >&2
    exit 1
fi
echo "no forbidden terms found"
