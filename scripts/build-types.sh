#!/bin/bash
# Emits .d.ts files for one Orbit package into dist/.
#
# Works in both layouts:
#   - monorepo:   bash scripts/build-types.sh <package-dir-name>
#   - standalone: bash scripts/build-types.sh   (package root is repo root,
#                 as shipped by sync-repo.sh)
#
# tsconfig path aliases pull workspace sources into the program, so emitted
# files nest under .types-tmp/packages/<pkg>/src. Only the target package's
# src subtree is copied to dist/, preserving subpaths (e.g. core's
# dist/container/index.d.ts and dist/metadata/index.d.ts). Test files are
# excluded so no *.test.d.ts is ever shipped, and stale declaration files are
# removed from dist/ while keeping the JS emitted by `bun run build`.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
pkg=""

if [ -n "${1:-}" ] && [ -d "$here/../packages/$1" ]; then
  pkg="$1"
  pkg_dir="$here/../packages/$pkg"
  root_dir="../.."
  layout="monorepo"
elif [ -d "$here/../src" ]; then
  pkg_dir="$here/.."
  root_dir="./src"
  layout="standalone"
  pkg="$(basename "$(cd "$pkg_dir" && pwd)")"
else
  echo "build-types: package directory not found for '${1:-}'" >&2
  exit 1
fi

cd "$pkg_dir"

tmp_dir=".types-tmp"
tmp_tsconfig=".types-tsconfig.json"

cleanup() {
  rm -rf "$tmp_dir" "$tmp_tsconfig"
}
trap cleanup EXIT

rm -rf "$tmp_dir" "$tmp_tsconfig"

cat > "$tmp_tsconfig" <<JSON
{
  "extends": "./tsconfig.json",
  "compilerOptions": {
    "declaration": true,
    "declarationMap": false,
    "emitDeclarationOnly": true,
    "noEmit": false,
    "outDir": "./$tmp_dir",
    "declarationDir": "./$tmp_dir",
    "rootDir": "$root_dir"
  },
  "include": ["src/**/*.ts", "src/**/*.tsx"],
  "exclude": [
    "node_modules",
    "dist",
    "$tmp_dir",
    "**/*.test.ts",
    "**/*.test.tsx",
    "**/*.spec.ts",
    "**/*.spec.tsx",
    "**/__tests__/**"
  ]
}
JSON

tsc_bin="$here/../node_modules/.bin/tsc"
if [ ! -x "$tsc_bin" ]; then
  if command -v tsc >/dev/null 2>&1; then
    tsc_bin="$(command -v tsc)"
  else
    echo "build-types: tsc not found (looked at $here/../node_modules/.bin/tsc)" >&2
    exit 1
  fi
fi

if ! "$tsc_bin" -p "$tmp_tsconfig"; then
  echo "build-types: declaration emit failed for $pkg ($layout)" >&2
  exit 1
fi

# Locate the emitted src tree for the target package.
src_root=""
if [ "$layout" = "monorepo" ]; then
  src_root="$tmp_dir/packages/$pkg/src"
  if [ ! -f "$src_root/index.d.ts" ]; then
    entry="$(find "$tmp_dir" -path "*/$pkg/src/index.d.ts" -print -quit 2>/dev/null || true)"
    if [ -n "$entry" ]; then src_root="$(dirname "$entry")"; fi
  fi
else
  src_root="$tmp_dir"
  if [ ! -f "$src_root/index.d.ts" ] && [ -f "$tmp_dir/src/index.d.ts" ]; then
    src_root="$tmp_dir/src"
  fi
fi
if [ ! -f "$src_root/index.d.ts" ]; then
  entry="$(find "$tmp_dir" -name index.d.ts -print 2>/dev/null | awk '{print length, $0}' | sort -n | head -1 | cut -d' ' -f2- || true)"
  if [ -n "$entry" ]; then src_root="$(dirname "$entry")"; fi
fi
if [ ! -f "$src_root/index.d.ts" ]; then
  echo "build-types: no index.d.ts emitted for $pkg" >&2
  exit 1
fi

mkdir -p dist
# Drop stale declarations (including old test .d.ts from earlier runs) but
# keep the JS bundles produced by `bun run build`.
find dist -type f \( -name '*.d.ts' -o -name '*.d.ts.map' \) -delete
cp -R "$src_root"/. dist/

if [ -n "$(find dist -type f \( -name '*.test.d.ts' -o -name '*.spec.d.ts' \) -print -quit)" ]; then
  echo "build-types: test declarations found in dist for $pkg" >&2
  exit 1
fi

echo "declarations -> dist ($pkg)"
