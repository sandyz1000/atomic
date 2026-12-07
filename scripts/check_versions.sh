#!/bin/sh
# Fail when the release version differs between the places that carry it.
#
# The version in `[workspace.package]` of Cargo.toml is the source of truth. The script checks:
#   1. Every workspace crate reports that version, and no member manifest hard-codes one.
#   2. npm packages (package.json, the package-lock.json header and linked-package entries) and
#      the version constants in atomic-js and pi-atomic use the same string.
#   3. Python projects use the PEP 440 spelling (0.1.0-beta.1 becomes 0.1.0b1).
#   4. The Helm chart `version`, `appVersion` and default image tag match.
#   5. Container tags and `image.tag` values in docs and deploy READMEs match.
#   6. SECURITY.md, the release notes page and CHANGELOG.md name the version.
# Needs only sh, awk, sed, grep, jq and cargo (metadata only; nothing is built).

set -u
cd "$(dirname "$0")/.." || exit 1

TMP=$(mktemp -d) || exit 1
trap 'rm -rf "$TMP"' EXIT INT TERM

# Checks run in pipelines (subshells), so failures are recorded in a file.
fail() {
    printf 'version check: %s\n' "$*" >&2
    : >"$TMP/failed"
}

expect() { # expect <where> <actual> <wanted>
    if [ "$2" != "$3" ]; then
        fail "$1: found '$2', expected '$3'"
    fi
}

# The version of the root [workspace.package] table.
WORKSPACE=$(awk '
    /^\[/ { in_table = ($0 == "[workspace.package]") }
    in_table && /^version[[:space:]]*=/ { gsub(/^[^"]*"|"[^"]*$/, ""); print; exit }
' Cargo.toml)
if [ -z "$WORKSPACE" ]; then
    echo "version check: no version in [workspace.package] of Cargo.toml" >&2
    exit 1
fi

# PEP 440 spelling: 0.1.0-beta.1 -> 0.1.0b1, 0.1.0-rc.2 -> 0.1.0rc2, 0.1.0 -> 0.1.0.
PEP440=$(printf '%s' "$WORKSPACE" | sed -E 's/-alpha\.?/a/; s/-beta\.?/b/; s/-rc\.?/rc/')

# 1. Cargo packages.
META=$(cargo metadata --no-deps --format-version 1) || {
    echo "version check: cargo metadata failed" >&2
    exit 1
}
printf '%s' "$META" | jq -r '.packages[] | "\(.name) \(.version)"' | while read -r name version; do
    [ "$version" = "$WORKSPACE" ] || fail "crate $name: found $version, expected $WORKSPACE"
done

# A member manifest must inherit the version. The root [package] table is checked as well.
for manifest in Cargo.toml crates/*/Cargo.toml examples/*/Cargo.toml; do
    awk -v file="$manifest" '
        /^\[/ { in_package = ($0 == "[package]") }
        in_package && /^version[[:space:]]*=[[:space:]]*"/ {
            printf "version check: %s hard-codes a version; use version.workspace = true\n", file
            bad = 1
        }
        END { exit bad }
    ' "$manifest" >&2 || : >"$TMP/failed"
done

# 2. npm packages.
for dir in crates/atomic-js packages/pi-atomic docs examples/ts-demo; do
    [ -f "$dir/package.json" ] || continue
    expect "$dir/package.json" "$(jq -r .version "$dir/package.json")" "$WORKSPACE"
    if [ -f "$dir/package-lock.json" ]; then
        expect "$dir/package-lock.json (version)" "$(jq -r .version "$dir/package-lock.json")" "$WORKSPACE"
        expect "$dir/package-lock.json (root package)" \
            "$(jq -r '.packages[""].version' "$dir/package-lock.json")" "$WORKSPACE"
        # A linked workspace package is recorded under its relative path.
        jq -r '.packages | to_entries[] | select(.key | test("atomic-js$")) | select(.key | startswith("node_modules") | not) | "\(.key) \(.value.version)"' \
            "$dir/package-lock.json" | while read -r key version; do
            [ "$version" = "$WORKSPACE" ] || fail "$dir/package-lock.json entry $key: found $version, expected $WORKSPACE"
        done
    fi
done

js_const=$(sed -n "s/^const PACKAGE_VERSION = '\(.*\)'.*/\1/p" crates/atomic-js/index.ts)
expect "crates/atomic-js/index.ts PACKAGE_VERSION" "$js_const" "$WORKSPACE"

mcp_version=$(sed -n 's/.*new McpServer({ name: "pi-atomic", version: "\([^"]*\)".*/\1/p' packages/pi-atomic/src/app.ts)
expect "packages/pi-atomic/src/app.ts McpServer version" "$mcp_version" "$WORKSPACE"

# 3. Python projects.
for file in crates/atomic-py/pyproject.toml examples/py-demo/pyproject.toml; do
    [ -f "$file" ] || continue
    py_version=$(awk '
        /^\[/ { in_project = ($0 == "[project]") }
        in_project && /^version[[:space:]]*=/ { gsub(/^[^"]*"|"[^"]*$/, ""); print; exit }
    ' "$file")
    expect "$file" "$py_version" "$PEP440"
done
init_version=$(grep -rhoE '__version__ *= *"[^"]*"' crates/atomic-py/python 2>/dev/null | head -1 | sed 's/.*"\(.*\)"/\1/')
[ -z "$init_version" ] || expect "atomic-py __version__" "$init_version" "$PEP440"

# 4. Helm chart.
chart=deploy/helm/atomic/Chart.yaml
expect "$chart version" "$(sed -n 's/^version:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' "$chart")" "$WORKSPACE"
expect "$chart appVersion" "$(sed -n 's/^appVersion:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' "$chart")" "$WORKSPACE"
expect "deploy/helm/atomic/values.yaml image.tag" \
    "$(awk '/^image:/ { in_image = 1; next } /^[^[:space:]#]/ { in_image = 0 }
        in_image && /^[[:space:]]+tag:/ { gsub(/^[^"]*"|"[^"]*$/, ""); print; exit }' deploy/helm/atomic/values.yaml)" \
    "$WORKSPACE"

# 5. Container tags and image.tag values in docs and READMEs.
for file in README.md deploy/README.md deploy/Dockerfile deploy/Dockerfile.worker docs/src/content/docs/guides/*.md docs/src/content/docs/*.md; do
    [ -f "$file" ] || continue
    grep -n -o -E '(/[a-z][a-z0-9_-]*:[0-9]+\.[0-9][0-9A-Za-z.+-]*|image\.tag=[0-9][0-9A-Za-z.+-]*)' "$file" | while IFS=: read -r line ref; do
        tag=${ref#*[:=]}
        [ "$tag" = "$WORKSPACE" ] || fail "$file:$line: tag $tag, expected $WORKSPACE"
    done
done

# 6. Documents that name the release.
grep -q -F "\`$WORKSPACE\`" SECURITY.md || fail "SECURITY.md does not name $WORKSPACE"
grep -q -F "$WORKSPACE" docs/src/content/docs/release-notes.md || fail "release-notes.md does not name $WORKSPACE"
grep -q -E "^## $(printf '%s' "$WORKSPACE" | sed 's/\./\\./g')( |$)" CHANGELOG.md || fail "CHANGELOG.md has no '## $WORKSPACE' section"

if [ -e "$TMP/failed" ]; then
    exit 1
fi
printf 'version check: all versions match %s (Python %s)\n' "$WORKSPACE" "$PEP440"
