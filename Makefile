# Team number: job ids are T<TEAM>-1, T<TEAM>-2, ...  (`make TEAM=7` to override)
TEAM ?= 19
CFLAGS = -Wall -O2 -pthread -DTEAM=$(TEAM)

all: server worker client

server: src/server.c src/common.h src/journal.h
	gcc $(CFLAGS) -o server src/server.c

worker: src/worker.c src/common.h
	gcc $(CFLAGS) -o worker src/worker.c

client: src/client.c src/common.h
	gcc $(CFLAGS) -o client src/client.c

clean:
	rm -f server worker client

.PHONY: all clean
