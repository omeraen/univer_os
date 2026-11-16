# Person 5: Automate the required behavior, cleanup, and shutdown checks.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source tests/common.sh
test_init self-check
make --no-print-directory all

start_server
start_worker 1
pass '1/12: build and startup contract'

id=$(submit 'echo hello' 10)
wait_state "$id" 'DONE 0'
client fetch "$id" >"$TEST_DIR/hello.actual"
printf 'hello\n' >"$TEST_DIR/hello.expected"
cmp "$TEST_DIR/hello.expected" "$TEST_DIR/hello.actual"
pass '2/12: submit, successful status and exact fetch'

id=$(submit 'exit 3' 10)
wait_state "$id" 'DONE 3'
client fetch "$id" >"$TEST_DIR/exit.actual"
[[ ! -s $TEST_DIR/exit.actual ]] || fail 'exit 3 produced unexpected output'
id=$(submit 'ls /nonexistent' 10)
wait_state "$id" 'DONE 2'
client fetch "$id" >"$TEST_DIR/ls.actual"
grep -q 'No such file' "$TEST_DIR/ls.actual"
pass '3/12: nonzero shell exit statuses and stderr capture'

id=$(submit 'sleep 100' 2)
wait_state "$id" 'KILLED TIMEOUT' 4
assert_no_sleep 'sleep 100'
pass '4/12: timeout kills shell and descendants'

id=$(submit 'sleep 30' 60)
wait_state "$id" RUNNING
expect_cli 0 "$id CANCELLED" cancel "$id"
wait_state "$id" CANCELLED
assert_no_sleep 'sleep 30'
pass '5/12: running cancellation'

ids=()
for ((i = 0; i < 3; i++)); do ids+=("$(submit 'sleep 3' 10)"); done
deadline=$((SECONDS + 12))
while :; do
    count=$(pgrep -xfc 'sleep 3' || true)
    ((count <= 1)) || fail "K=1 allowed $count simultaneous sleep processes"
    completed=0
    for id in "${ids[@]}"; do
        state=$(client status "$id")
        if [[ $state == "$id DONE 0" ]]; then completed=$((completed + 1)); fi
    done
    [[ $completed == 3 ]] && break
    ((SECONDS <= deadline)) || fail 'three sequential jobs exceeded 12 seconds'
    sleep 0.1
done
pass '6/12: worker K=1 is respected'

pids=()
batch_start=$SECONDS
for ((i = 0; i < 8; i++)); do
    timeout 5 ./client 127.0.0.1 "$PORT" submit 'sleep 2' 10 \
        >"$TEST_DIR/concurrent-$i.id" 2>"$TEST_DIR/concurrent-$i.err" &
    pids+=("$!")
    MANAGED_PIDS+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid" || fail 'concurrent submission failed'; done
((SECONDS - batch_start <= 2)) || fail 'eight submissions took more than 2 seconds'
[[ $(cat "$TEST_DIR"/concurrent-*.id | sort -u | wc -l) == 8 ]] ||
    fail 'concurrent submissions did not return eight unique IDs'
for ((i = 0; i < 8; i++)); do
    id=$(cat "$TEST_DIR/concurrent-$i.id")
    wait_state "$id" 'DONE 0' 25
done
((SECONDS - batch_start <= 25)) || fail 'eight sleep jobs exceeded 25 seconds'
pass '7/12: eight concurrent clients'

exec {silent_fd}<>"/dev/tcp/127.0.0.1/$PORT"
silent_start=$SECONDS
id=$(submit 'echo x' 10)
((SECONDS - silent_start <= 2)) || fail 'silent client blocked a submission'
exec {silent_fd}>&-
wait_state "$id" 'DONE 0'
pass '8/12: silent TCP client does not block other clients'

unknown_id="${id%-*}-999999"
expect_cli 2 "$unknown_id UNKNOWN" status "$unknown_id"
pass '9/12: unknown ID returns exit code 2'

sleep 0.2
assert_no_zombies "$WORKER_PID"
pass '10/12: worker has no zombie children'

sleep 0.2
server_fds_before=$(fd_count "$SERVER_PID")
worker_fds_before=$(fd_count "$WORKER_PID")
ids=()
for ((i = 0; i < 100; i++)); do ids+=("$(submit 'echo hi' 10)"); done
for id in "${ids[@]}"; do wait_state "$id" 'DONE 0' 15; done
sleep 0.2
[[ $(fd_count "$SERVER_PID") == "$server_fds_before" ]] || fail 'server leaked file descriptors'
[[ $(fd_count "$WORKER_PID") == "$worker_fds_before" ]] || fail 'worker leaked file descriptors'
assert_no_zombies "$WORKER_PID"
pass '11/12: 100 jobs leave descriptor counts unchanged'

id=$(submit 'sleep 30' 60)
wait_state "$id" RUNNING
stop_process "$WORKER_PID" worker
wait_state "$id" 'KILLED SIGNAL 9' 2
assert_no_sleep 'sleep 30'
stop_process "$SERVER_PID" server
# A new log ensures readiness cannot match the previous process's startup.
mv "$TEST_DIR/server.log" "$TEST_DIR/server-before-restart.log"
start_server
pass '12/12: SIGTERM cleanup and immediate port reuse'

id=$(submit 'echo must-not-run' 10)
wait_state "$id" QUEUED
expect_cli 0 "$id CANCELLED" cancel "$id"
expect_cli 0 "$id CANCELLED" status "$id"
expect_cli 1 "$id ALREADY FINISHED" cancel "$id"
client fetch "$id" >"$TEST_DIR/queued-cancel.actual"
[[ ! -s $TEST_DIR/queued-cancel.actual ]] || fail 'cancelled queued job produced output'
pending_id=$(submit 'echo pending' 10)
expect_cli 1 '' fetch "$pending_id"
[[ $(cat "$TEST_DIR/client.stderr") == "$pending_id NOT FINISHED" ]] ||
    fail 'unfinished fetch must report only to stderr'
for verb in cancel fetch; do expect_cli 2 "$unknown_id UNKNOWN" "$verb" "$unknown_id"; done
pass 'extra: queued cancellation and unfinished/unknown fetch contracts'

printf -v low_command 'printf L >> %q' "$TEST_DIR/priority.order"
printf -v high_command 'printf H >> %q' "$TEST_DIR/priority.order"
low_id=$(submit "$low_command" 10 0)
high_id=$(submit "$high_command" 10 9)
start_worker 1
wait_state "$high_id" 'DONE 0'
wait_state "$low_id" 'DONE 0'
wait_state "$pending_id" 'DONE 0'
[[ $(cat "$TEST_DIR/priority.order") == HL ]] || fail 'higher priority did not run first'
pass 'extra: priority scheduling picks the highest priority queued job'

id=$(submit 'printf "A\000B\n"; printf "err\tend" >&2' 10)
wait_state "$id" 'DONE 0'
client fetch "$id" >"$TEST_DIR/binary.actual"
printf 'A\000B\nerr\tend' >"$TEST_DIR/binary.expected"
cmp "$TEST_DIR/binary.expected" "$TEST_DIR/binary.actual"
id=$(submit $'printf "first\\tline\\n"\nprintf "%s\\n" "a b" | tr " " "_"' 10)
wait_state "$id" 'DONE 0'
client fetch "$id" >"$TEST_DIR/quoted.actual"
printf 'first\tline\na_b\n' >"$TEST_DIR/quoted.expected"
cmp "$TEST_DIR/quoted.expected" "$TEST_DIR/quoted.actual"
pass 'extra: binary output, multiline command, pipes and quotes'

id=$(submit 'head -c 70000 /dev/zero' 10)
wait_state "$id" 'DONE 0'
client fetch "$id" >"$TEST_DIR/large.actual"
[[ $(wc -c <"$TEST_DIR/large.actual") == 65536 ]] || fail 'output was not capped at 64 KiB'
head -c 65536 /dev/zero >"$TEST_DIR/large.expected"
cmp "$TEST_DIR/large.expected" "$TEST_DIR/large.actual"
id=$(submit 'kill -TERM $$' 10)
wait_state "$id" 'KILLED SIGNAL 15'
pass 'extra: output truncation and honest external-signal status'

stop_process "$WORKER_PID" worker
printf -v old_command 'printf O >> %q' "$TEST_DIR/aging.order"
printf -v new_command 'printf N >> %q' "$TEST_DIR/aging.order"
old_id=$(submit "$old_command" 10 8)
sleep 5.2
new_id=$(submit "$new_command" 10 9)
start_worker 1
wait_state "$old_id" 'DONE 0'
wait_state "$new_id" 'DONE 0'
[[ $(cat "$TEST_DIR/aging.order") == ON ]] || fail 'aging did not break the tie in favor of the old job'
pass 'extra: priority aging prevents the older job losing a tie'

stop_process "$WORKER_PID" worker
start_worker 2
gate="$TEST_DIR/release"
ids=()
for ((i = 0; i < 2; i++)); do
    printf -v command 'printf started > %q; while [ ! -e %q ]; do sleep 0.05; done' \
        "$TEST_DIR/slot-$i.started" "$gate"
    ids+=("$(submit "$command" 10)")
done
wait_file "$TEST_DIR/slot-0.started"
wait_file "$TEST_DIR/slot-1.started"
for id in "${ids[@]}"; do expect_cli 0 "$id RUNNING" status "$id"; done
start_worker 1
printf -v command 'printf started > %q; while [ ! -e %q ]; do sleep 0.05; done' \
    "$TEST_DIR/slot-2.started" "$gate"
ids+=("$(submit "$command" 10)")
wait_file "$TEST_DIR/slot-2.started"
touch "$gate"
for id in "${ids[@]}"; do wait_state "$id" 'DONE 0'; done
pass 'extra: K=2 runs concurrently and a second worker adds capacity'

for bad_timeout in 0 -1 abc; do expect_cli 1 '' submit 'echo bad' "$bad_timeout"; done
expect_cli 1 '' submit 'echo bad' 10 10
expect_cli 1 '' submit 'echo bad' 10 -1
stop_process "$SERVER_PID" server
expect_cli 3 '' status "$unknown_id"
[[ $(cat "$TEST_DIR/client.stderr") == "client: cannot connect to 127.0.0.1:$PORT" ]] ||
    fail 'connection error does not match the CLI contract'
pass 'extra: input validation and exact connection-failure contract'

printf '\nAll 12 core scenarios and extended checks passed.\n'
