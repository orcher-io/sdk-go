#!/usr/bin/env bash
# Checks that every platform's module compiles and holds a library for that
# platform.
set -euo pipefail
cd "$(dirname "$0")/.."

while read -r platform target _; do
  [[ -e $platform/go.mod ]] || { echo "$platform is missing"; exit 1; }
  (cd "$platform" && go vet .)
  kind=$(gzip -dc "$platform/library.gz" | file -b -)
  case $target in
    x86_64-*-linux-*) want='ELF 64-bit.*x86-64' ;;
    aarch64-*-linux-*) want='ELF 64-bit.*aarch64' ;;
    x86_64-apple-*) want='Mach-O 64-bit.*x86_64' ;;
    aarch64-apple-*) want='Mach-O 64-bit.*arm64' ;;
    x86_64-pc-windows-*) want='PE32\+.*x86-64' ;;
    aarch64-pc-windows-*) want='PE32\+.*[Aa]arch64' ;;
  esac
  [[ $kind =~ $want ]] || { echo "$platform holds: $kind"; exit 1; }
  echo "$platform: $(du -k "$platform/library.gz" | cut -f1) KB, $kind" | cut -c1-120
done <scripts/platforms.txt
