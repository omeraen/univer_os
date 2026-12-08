#!/bin/sh
# Ulugbek - independent, process-local scheduler checks.
set -eu

repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
build=$(mktemp -d "${TMPDIR:-/tmp}/os-scheduler-tests.XXXXXX")
trap 'rm -rf -- "$build"' EXIT HUP INT TERM

cc=${CC:-cc}
flags="-O2 -g -Wall -Wextra -Werror -Wpedantic -Wshadow -Wconversion -pthread"
case ${SANITIZE:-0} in
    0) sanitizer= ;;
    1) sanitizer=address,undefined ;;
    address|undefined|address,undefined) sanitizer=$SANITIZE ;;
    *) printf 'Unsupported SANITIZE value\n' >&2; exit 2 ;;
esac
if [ -n "$sanitizer" ]; then
    flags="$flags -O1 -fsanitize=$sanitizer -fno-omit-frame-pointer"
fi

"$cc" $flags -I"$repo/include" \
    "$repo/src/scheduler/scheduler.c" "$repo/tests/test_scheduler.c" \
    -o "$build/test_scheduler"
timeout 20 "$build/test_scheduler"
