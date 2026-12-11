#!/bin/sh
# Clean build followed by the complete scheduler, TCP, and end-to-end suites.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
make -C "$repo" clean
make -C "$repo" -j3
make -C "$repo" check
