CC ?= cc
CFLAGS ?= -O2 -g -Wall -Wextra -Wpedantic
CPPFLAGS ?=
LDFLAGS ?=
LDLIBS ?=

INCLUDES = -Iinclude -Isrc
THREADS = -pthread

SERVER_SRC = src/server.c src/scheduler/dispatch.c src/scheduler/scheduler.c src/jobs/jobs.c src/jobs/recovery.c
WORKER_SRC = src/worker/worker.c src/worker/executor.c
CLIENT_SRC = src/client/client.c src/protocol/protocol.c

.PHONY: all clean check check-dispatch check-scheduler check-worker check-executor
all: server worker client

server: $(SERVER_SRC) include/dispatch.h include/scheduler.h src/scheduler/scheduler_internal.h \
        src/journal.h include/jobs.h include/recovery.h
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(SERVER_SRC) $(LDFLAGS) $(LDLIBS) -o $@

worker: $(WORKER_SRC) include/executor.h src/net.h
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(WORKER_SRC) $(LDFLAGS) $(THREADS) $(LDLIBS) -o $@

client: $(CLIENT_SRC) include/protocol.h src/net.h
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(CLIENT_SRC) $(LDFLAGS) $(LDLIBS) -o $@

check: all check-scheduler check-dispatch check-worker check-executor

check-scheduler:
	./tests/test_scheduler.sh

check-dispatch: server
	python3 tests/test_dispatch.py ./server

check-worker: all
	python3 tests/test_worker.py ./server ./worker ./client

check-executor:
	@tmp=$$(mktemp -d "$${TMPDIR:-/tmp}/os-executor-tests.XXXXXX"); \
	trap 'rm -rf -- "$$tmp"' EXIT HUP INT TERM; \
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(THREADS) \
		src/worker/executor.c tests/test_executor.c $(LDFLAGS) $(LDLIBS) \
		-o "$$tmp/test_executor"; \
	timeout 45 "$$tmp/test_executor"

clean:
	$(RM) server worker client
