# SOC 3010 Operating Systems — Term Project: job runner

**Team:** 19

**Team leader:** Mirzaxidov Mirakmal (U2410143)

| Member | ID |
|---|---|
| Mirzaxidov Mirakmal | U2410143 |
| Egamberdiyev Sardor | U2410069 |

A team of two still declares all five components (Details 1 §3):

| Component | Owner |
|---|---|
| Protocol and client (`src/client.c`, `src/common.h`) | Egamberdiyev Sardor |
| Scheduler and policy (`pick_next`, `dispatch` in `src/server.c`) | Mirzaxidov Mirakmal |
| Worker and limits (`src/worker.c`) | Egamberdiyev Sardor |
| Durability and recovery (`apply`, `set_state`, journal replay in `src/server.c`) | Mirzaxidov Mirakmal |
| Operations and report (`Makefile`, `report.pdf`, testing and load: `tests/check.sh`) | Mirzaxidov Mirakmal |

## Build and run

```
make                                  # server, worker, client in the root
./server 5000                         # machine A
./worker <address of A> 5000 [K]      # machine B (ip a on A gives its address)
./client <address of A> 5000 submit "echo hello" 10 [priority 0-9]
./client <address of A> 5000 status|cancel|fetch T19-1
tests/check.sh                        # rows 1-13 on 127.0.0.1 (Ubuntu)
```

The server keeps `jobs.log` (the journal) and `out/` (one output file per job)
in the directory it was started from.

## Protocol

TCP, one line per message ending in `\n`. Only the output of a job travels as
raw bytes, after a line that gives its length.

Client → server (one request per connection, the server closes after the answer):

| Request | Answer |
|---|---|
| `SUBMIT <timeout> <priority> <command>` | `0 T19-7` |
| `STATUS <id>` | `0 T19-7 RUNNING` (or `QUEUED`, `DONE 3`, `KILLED TIMEOUT`, `KILLED SIGNAL 9`, `CANCELLED`) |
| `CANCEL <id>` | `0 T19-7 CANCELLED` · `1 T19-7 ALREADY FINISHED` |
| `FETCH <id>` | `0 <length>` then `<length>` bytes · `1 T19-7 NOT FINISHED` |
| any verb, unknown id | `2 T19-99 UNKNOWN` |
| malformed request | `1 ERR <reason>` |

Every answer is `<client exit code> <text>`: the client prints the text and
exits with the code (`NOT FINISHED` and `ERR` go to standard error).

Worker ↔ server (the worker connects and stays connected):

| Direction | Message |
|---|---|
| worker → server | `HELLO <K>` — first line; this is how the server tells a worker from a client |
| server → worker | `RUN <id> <timeout> <command>` |
| server → worker | `KILL <id>` — cancel of a running job |
| worker → server | `RESULT <id> <length> <state>` then `<length>` bytes of output |

Output is captured up to **1 MiB** per job; the rest is read and discarded.

## Journal (`jobs.log`)

```
SUBMIT T19-7 <timeout> <priority> <command>
STATE T19-7 <state>
```
