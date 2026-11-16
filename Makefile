# Person 5: Build server, worker, and client, and provide a clean target.

CC ?= cc
TEAM_NUMBER ?= 0
CPPFLAGS += -D_POSIX_C_SOURCE=200809L -Iinclude -DTEAM_NUMBER=$(TEAM_NUMBER)
CFLAGS ?= -std=c11 -O2 -g -Wall -Wextra -Wpedantic

COMMON = src/client/protocol.c
HEADERS = include/protocol.h include/jobs.h include/scheduler.h

.PHONY: all clean test check load

all: server worker client

server: src/server.c src/jobs/jobs.c src/scheduler/scheduler.c $(COMMON) $(HEADERS)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/server.c src/jobs/jobs.c src/scheduler/scheduler.c $(COMMON) $(LDLIBS)

worker: src/worker/worker.c $(COMMON) include/protocol.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/worker/worker.c $(COMMON) $(LDLIBS)

client: src/client/client.c $(COMMON) include/protocol.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ src/client/client.c $(COMMON) $(LDLIBS)

test check: all
	bash tests/self_check.sh

load: all
	bash tests/load.sh

clean:
	rm -f server worker client
