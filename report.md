# Term Project report — Team 19

Mirzaxidov Mirakmal (U2410143, team leader) · Egamberdiyev Sardor (U2410069)

## 1. Design in one diagram

```
  machine A                                      machine B
 +--------------------------------------+        +-------------------------------+
 | ./client ──TCP: 1 request, 1 answer──┐         | ./worker <A> 5000 K           |
 | ./client ──────────────────────────┐ │         |   poll(): server socket +     |
 |                                    v v  TCP    |           one pipe per job    |
 | ./server 5000  ── thread per conn. ────────────|   fork → setpgid → /bin/sh -c |
 |   job table + mutex (one table)    <── worker connects to the server           |
 |   jobs.log  (journal, cwd)         |           |   child stdout+stderr → pipe  |
 |   out/<id>  (output, cwd)          |           |   up to K children at once    |
 +--------------------------------------+        +-------------------------------+
```

Clients and workers both connect to the server's one port; the first line
(`HELLO <K>`) tells a worker from a client. The job table, `jobs.log` and `out/`
live only on the server's machine. The worker keeps no state on disk.

## 2. The protocol

One line per message, ending in `\n`.

- `SUBMIT <timeout> <prio> <command>` (client) → `0 <id>`
- `STATUS <id>` (client) → `0 <id> <state>`
- `CANCEL <id>` (client) → `0 <id> CANCELLED` / `1 <id> ALREADY FINISHED`
- `FETCH <id>` (client) → `0 <length>` + bytes / `1 <id> NOT FINISHED`
- unknown id → `2 <id> UNKNOWN`
- `HELLO <K>` (worker, first line)
- `RUN <id> <timeout> <command>` (server → worker)
- `KILL <id>` (server → worker)
- `RESULT <id> <length> <state>` + bytes (worker → server)

Every client answer starts with the client's exit code, so the client prints
the text and exits with that code. The answer to `FETCH` (and `RESULT`) may hold
many lines and may not end in a newline: it is length-prefixed, and the reader
reads exactly `<length>` bytes.

## 3. The policy and a trace that proves it

Priority with aging: effective priority = priority + seconds waited / 10. The
highest effective priority runs first, and a tie goes to the older id, so jobs
without a priority run FIFO and a low-priority job cannot starve.

Real run, K = 1, server on `ubuntu` (192.168.139.58), worker on `os-hw2`
(192.168.139.109). `sleep 15` holds the slot; A (prio 0) is submitted, then 12 s
later B (prio 1), C (prio 2), D (prio 9):

```
server: dispatch T19-1 prio=0 waited=0s eff=0 -> worker 0 (1/1 busy)    sleep 15
server: dispatch T19-5 prio=9 waited=3s eff=9 -> worker 0 (1/1 busy)    D
server: dispatch T19-4 prio=2 waited=3s eff=2 -> worker 0 (1/1 busy)    C
server: dispatch T19-2 prio=0 waited=16s eff=1 -> worker 0 (1/1 busy)   A: aged 0 -> 1
server: dispatch T19-3 prio=1 waited=4s eff=1 -> worker 0 (1/1 busy)    B: tie, A is older
```

## 4. Part 2: the journal

Line format: `SUBMIT T19-7 <timeout> <prio> <command>` and `STATE T19-7 <state>`.
Every state change goes through `set_state()`. It calls `journal_append` (which
does `write` + `fsync`), then `apply`, and only then answers. All of this runs
under the table mutex, so the order of lines in the file is the order of
changes. A finished job's output is written and `fsync`ed to `out/<id>` before
its final `STATE` line.

At start the server:

1. reads `jobs.log` line by line with `apply()`, which never writes, and sets
   the next id past the highest seen;
2. turns every RUNNING job back to QUEUED (the worker that ran it was stopped);
3. calls `journal_open` (which cuts a torn last line);
4. listens.

A command that must not run twice: `echo paid >> ledger.txt` (or any payment or
POST). If the server dies while it runs, the job comes back as QUEUED and runs
again from the start, so the line is appended twice. Journalling cannot tell
whether the side effect already happened.

## 5. One real failure

**What went wrong.** We first built on macOS, where all three programs
compiled cleanly. The first build on Ubuntu 24.04, the platform that is
checked, printed this:

```
gcc -Wall -O2 -pthread -DTEAM=12 -o server src/server.c
src/server.c: In function 'on_term':
src/server.c:407:5: warning: ignoring return value of 'write' declared with
  attribute 'warn_unused_result' [-Wunused-result]
  407 |     write(1, msg, sizeof msg - 1);
```

**How we found the cause.** The line is in the SIGTERM handler, which may only
call async-signal-safe functions, so it uses `write`, not `printf`. Ubuntu's gcc
turns on `_FORTIFY_SOURCE` at `-O2`, and then glibc declares `write` with
`warn_unused_result`. The macOS C library has no such attribute, so the same
code was silent there. The same build also showed that macOS could never run our
checks at all: rows 10 and 11 need `ps --ppid` and `/proc/<pid>/fd`, and neither
exists on macOS.

**What we changed.** The handler now checks the result of `write`. If the
shutdown line cannot be printed, the handler still closes the socket and exits,
because the server is going down either way. More importantly, we stopped trusting
macOS builds. Every build and every run of `tests/check.sh` (rows 1–13) now
happens on Ubuntu 24.04 in a virtual machine, and the two-machine run uses two
such machines.

## 6. Who owns what

| Component | Owner |
|---|---|
| Protocol and client | Egamberdiyev Sardor |
| Scheduler and policy | Mirzaxidov Mirakmal |
| Worker and limits | Egamberdiyev Sardor |
| Durability and recovery | Mirzaxidov Mirakmal |
| Operations and report (+ testing and load) | Mirzaxidov Mirakmal |
