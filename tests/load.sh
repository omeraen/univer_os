#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo"
python3 tests/test_dispatch.py ./server
python3 tests/test_worker.py ./server ./worker ./client
