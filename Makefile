# Server target. Operations owns the final three-program build.
CC ?= cc
CFLAGS ?= -O2 -g -Wall -Wextra

SERVER_SRC = src/server.c src/scheduler/dispatch.c src/scheduler/scheduler.c
SERVER_HDR = include/dispatch.h include/scheduler.h

server: $(SERVER_SRC) $(SERVER_HDR)
	$(CC) $(CPPFLAGS) -Iinclude $(CFLAGS) $(SERVER_SRC) $(LDFLAGS) -pthread $(LDLIBS) -o $@

.PHONY: check-dispatch clean
check-dispatch: server
	python3 tests/test_dispatch.py ./server

clean:
	$(RM) server
