#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
make -C "$repo" clean
make -C "$repo" -j3
make -C "$repo" check
