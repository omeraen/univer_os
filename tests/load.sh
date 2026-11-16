# Person 5: Test concurrent clients and file descriptor leaks under load.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source tests/common.sh
test_init load
make --no-print-directory all

JOBS=${JOBS:-100}
CLIENTS=${CLIENTS:-8}
WORKER_SLOTS=${WORKER_SLOTS:-4}
[[ $JOBS =~ ^[1-9][0-9]*$ && $CLIENTS =~ ^[1-9][0-9]*$ ]] ||
    fail 'JOBS and CLIENTS must be positive integers'
((JOBS <= 3000 && CLIENTS <= 64)) || fail 'use JOBS<=3000 and CLIENTS<=64'
[[ $WORKER_SLOTS =~ ^[1-9][0-9]*$ ]] || fail 'WORKER_SLOTS must be a positive integer'
((WORKER_SLOTS <= 64)) || fail 'WORKER_SLOTS must not exceed 64'

start_server
start_worker "$WORKER_SLOTS"
warmup=$(submit 'echo warmup' 10)
wait_state "$warmup" 'DONE 0'
sleep 0.2
server_fds_before=$(fd_count "$SERVER_PID")
worker_fds_before=$(fd_count "$WORKER_PID")

for ((offset = 0; offset < JOBS; offset += CLIENTS)); do
    pids=()
    for ((i = offset; i < offset + CLIENTS && i < JOBS; i++)); do
        timeout 5 ./client 127.0.0.1 "$PORT" submit "printf 'job-$i\n'" 10 \
            >"$TEST_DIR/job-$i.id" 2>"$TEST_DIR/job-$i.err" &
        pids+=("$!")
        MANAGED_PIDS+=("$!")
    done
    for pid in "${pids[@]}"; do wait "$pid" || fail 'concurrent submit failed'; done
done
[[ $(cat "$TEST_DIR"/job-*.id | sort -u | wc -l) == "$JOBS" ]] ||
    fail 'load submissions returned duplicate or missing IDs'

for ((i = 0; i < JOBS; i++)); do
    id=$(cat "$TEST_DIR/job-$i.id")
    wait_state "$id" 'DONE 0' 30
    client fetch "$id" >"$TEST_DIR/job-$i.actual"
    printf 'job-%s\n' "$i" >"$TEST_DIR/job-$i.expected"
    cmp "$TEST_DIR/job-$i.expected" "$TEST_DIR/job-$i.actual"
done
sleep 0.2
server_fds_after=$(fd_count "$SERVER_PID")
worker_fds_after=$(fd_count "$WORKER_PID")
[[ $server_fds_after == "$server_fds_before" ]] || fail 'server leaked file descriptors under load'
[[ $worker_fds_after == "$worker_fds_before" ]] || fail 'worker leaked file descriptors under load'
assert_no_zombies "$WORKER_PID"
pass "$JOBS jobs, $CLIENTS concurrent clients, K=$WORKER_SLOTS, unique IDs and exact output"
pass "descriptors unchanged: server $server_fds_before -> $server_fds_after; worker $worker_fds_before -> $worker_fds_after"
stop_process "$WORKER_PID" worker
stop_process "$SERVER_PID" server
printf '\nLoad check passed.\n'
