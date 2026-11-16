# Shared Bash helpers for isolated integration tests.

test_init() {
    export LC_ALL=C
    TEST_MAIN_PID=$BASHPID
    PORT=${PORT:-$((20000 + $$ % 30000))}
    TEST_DIR=${TEST_ARTIFACT_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/univer-os-$1.XXXXXX")}
    mkdir -p "$TEST_DIR"
    TEST_DIR=$(cd "$TEST_DIR" && pwd)
    SERVER_PID=
    WORKER_PID=
    WORKER_COUNT=0
    MANAGED_PIDS=()
    trap test_cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    printf 'Logs: %s\n' "$TEST_DIR"
}

test_cleanup() {
    local code=$?
    [[ $BASHPID == "$TEST_MAIN_PID" ]] || return 0
    trap - EXIT
    for pid in "${MANAGED_PIDS[@]}"; do
        kill -TERM "$pid" 2>/dev/null || true
    done
    for ((attempt = 0; attempt < 45; attempt++)); do
        local alive=0
        for pid in "${MANAGED_PIDS[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then alive=1; fi
        done
        [[ $alive == 1 ]] || break
        sleep 0.05
    done
    for pid in "${MANAGED_PIDS[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then kill -KILL "$pid" 2>/dev/null || true; fi
        wait "$pid" 2>/dev/null || true
    done
    if [[ $code != 0 ]]; then
        printf '\nTest failed. Recent server/worker logs:\n' >&2
        for log in "$TEST_DIR"/*.log; do
            [[ -f $log ]] || continue
            printf '\n%s\n' "$log" >&2
            tail -n 25 "$log" >&2
        done
    fi
    exit "$code"
}

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

pass() {
    printf 'PASS %s\n' "$*"
}

client() {
    timeout 5 ./client 127.0.0.1 "$PORT" "$@"
}

submit() {
    local id
    id=$(client submit "$@") || fail "submit failed: $*"
    [[ $id =~ ^T[0-9]+-[0-9]+$ ]] || fail "invalid job id: $id"
    printf '%s\n' "$id"
}

wait_log() {
    local pid=$1 file=$2 text=$3
    for ((attempt = 0; attempt < 60; attempt++)); do
        if grep -Fq "$text" "$file"; then return 0; fi
        kill -0 "$pid" 2>/dev/null || fail "process exited before: $text"
        sleep 0.05
    done
    fail "startup did not finish: $text"
}

start_server() {
    ./server "$PORT" >>"$TEST_DIR/server.log" 2>&1 &
    SERVER_PID=$!
    MANAGED_PIDS+=("$SERVER_PID")
    wait_log "$SERVER_PID" "$TEST_DIR/server.log" "server: listening on port $PORT"
    kill -0 "$SERVER_PID" 2>/dev/null || fail "server is not running"
}

start_worker() {
    WORKER_COUNT=$((WORKER_COUNT + 1))
    local log="$TEST_DIR/worker-$WORKER_COUNT.log"
    ./worker 127.0.0.1 "$PORT" "${1:-1}" >"$log" 2>&1 &
    WORKER_PID=$!
    MANAGED_PIDS+=("$WORKER_PID")
    wait_log "$WORKER_PID" "$log" "worker: connected to 127.0.0.1:$PORT, K=${1:-1}"
    kill -0 "$WORKER_PID" 2>/dev/null || fail "worker is not running"
}

stop_process() {
    local pid=$1 label=$2
    kill -TERM "$pid" 2>/dev/null || fail "$label exited unexpectedly"
    for ((attempt = 0; attempt < 40; attempt++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid" || fail "$label exited with a failure status"
            return 0
        fi
        sleep 0.05
    done
    fail "$label did not exit within 2 seconds"
}

wait_state() {
    local id=$1 expected=$2 seconds=${3:-5} actual
    local deadline=$((SECONDS + seconds))
    while ((SECONDS <= deadline)); do
        actual=$(client status "$id") || fail "status failed for $id"
        if [[ $actual == "$id $expected" ]]; then return 0; fi
        case "$actual" in
            *" DONE "*|*" KILLED "*|*" CANCELLED")
                fail "unexpected state: $actual; expected $expected" ;;
        esac
        sleep 0.05
    done
    fail "$id did not reach $expected (last: $actual)"
}

expect_cli() {
    local expected_code=$1 expected_stdout=$2
    shift 2
    local actual_code=0 actual_stdout
    client "$@" >"$TEST_DIR/client.stdout" 2>"$TEST_DIR/client.stderr" || actual_code=$?
    [[ $actual_code == "$expected_code" ]] ||
        fail "client $*: exit $actual_code, expected $expected_code"
    actual_stdout=$(cat "$TEST_DIR/client.stdout")
    [[ $actual_stdout == "$expected_stdout" ]] ||
        fail "client $*: stdout '$actual_stdout', expected '$expected_stdout'"
}

fd_count() {
    ls -1 "/proc/$1/fd" | wc -l
}

assert_no_zombies() {
    local states
    states=$(ps -o stat= --ppid "$1" 2>/dev/null || true)
    if [[ $states == *Z* ]]; then fail "zombie child of process $1: $states"; fi
}

assert_no_sleep() {
    local command=$1
    for ((attempt = 0; attempt < 40; attempt++)); do
        if ! pgrep -xf "$command" >/dev/null; then return 0; fi
        sleep 0.05
    done
    fail "job descendant still running: $command"
}

wait_file() {
    local file=$1
    for ((attempt = 0; attempt < 60; attempt++)); do
        [[ -f $file ]] && return 0
        sleep 0.05
    done
    fail "expected job to create $file"
}
