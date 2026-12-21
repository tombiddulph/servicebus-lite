#!/usr/bin/env bash
set -Eeuo pipefail
export LC_ALL=C

# Run at the checkout or runner warmup root, including when .git is absent.
find . -type d \( -name .git -o -name bin -o -name obj -o -name node_modules \
    -o -name TestResults -o -name artifacts -o -name .venv \) -prune -o \
  -type f \( -iname global.json -o -iname '*.slnx' -o -iname '*.sln' \
    -o -iname '*.csproj' -o -iname '*.fsproj' -o -iname '*.vbproj' \
    -o -iname '*.props' -o -iname '*.targets' -o -iname nuget.config \
    -o -iname 'packages*.lock.json' \) -print0 |
  sort -z |
  while IFS= read -r -d '' file; do
    printf '%s\0' "$file"
    tr -d '\r' < "$file"
    printf '\0'
  done | sha256sum | awk '{print $1}'
