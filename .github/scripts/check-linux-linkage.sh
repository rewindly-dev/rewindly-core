#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

binary=${1:?expected a Linux binary}
deps=$(readelf -W -d "$binary")
if ! grep -Fq '[libc.so.6]' <<< "$deps"; then
  echo "::error::Expected a dynamic dependency on glibc"
  exit 1
fi
if grep -Fq '[libz.so' <<< "$deps"; then
  echo "::error::Expected statically linked zlib"
  exit 1
fi

versions=$(readelf -W --version-info "$binary" | grep -oE 'Name: GLIBC_[0-9.]+' | cut -d_ -f2)
highest=$(sort -V <<< "$versions" | tail -1)
echo "Highest required glibc symbol version: $highest"
if ! printf '%s\n' "$highest" 2.17 | sort -V -C; then
  echo "::error::Required glibc version exceeds 2.17"
  exit 1
fi
