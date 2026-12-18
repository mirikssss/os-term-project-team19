#!/bin/bash
# tests/check.sh - the 12 rows of Details 1 §5.4 and row 13 of Details 2 §4,
# run unattended on 127.0.0.1. Linux only (/proc, ps --ppid).
# Run from anywhere: tests/check.sh      (PORT=5001 tests/check.sh for another port)
cd "$(dirname "$0")/.." || exit 1
P=${PORT:-5000}
C="./client 127.0.0.1 $P"
L=tests/run                              # server and worker logs of this run
pass=0
fail=0
ok()  { echo "PASS  row $1"; pass=$((pass + 1)); }
bad() { echo "FAIL  row $1: $2"; fail=$((fail + 1)); }
# exited <pid>: the process is gone (or a zombie of this script)
exited() { local s; s=$(ps -o stat= -p "$1" 2>/dev/null); [ -z "$s" ] || [[ $s == Z* ]]; }
# wait_status <id> <expected line> <seconds>
wait_status() {
    local t=0
    while [ $t -lt $(($3 * 10)) ]; do
        [ "$($C status "$1")" = "$2" ] && return 0
        sleep 0.1
        t=$((t + 1))
    done
    return 1
}

mkdir -p $L
rm -f jobs.log
make -s || exit 1

# --- row 1: build and start ---------------------------------------------------
./server $P > $L/server.log 2>&1 &
SPID=$!
sleep 0.5
./worker 127.0.0.1 $P 1 > $L/worker.log 2>&1 &
WPID=$!
sleep 0.5
if [ -x server ] && [ -x worker ] && [ -x client ] &&
   grep -q "^server: listening on port $P$" $L/server.log &&
   grep -q "^worker: connected to 127.0.0.1:$P, K=1$" $L/worker.log; then ok 1
else bad 1 "start lines missing"; fi

# --- row 2: echo hello --------------------------------------------------------
id=$($C submit "echo hello" 10)
TEAMID=${id%%-*}                         # T12
sleep 2
s=$($C status "$id"); f=$($C fetch "$id")
if [ "$s" = "$id DONE 0" ] && [ "$f" = "hello" ]; then ok 2
else bad 2 "id='$id' status='$s' fetch='$f'"; fi

# --- row 3: exit codes ----------------------------------------------------------
a=$($C submit "exit 3" 10); b=$($C submit "ls /nonexistent" 10)
sleep 2
sa=$($C status "$a"); sb=$($C status "$b"); fb=$($C fetch "$b")
if [ "$sa" = "$a DONE 3" ] && [ "$sb" = "$b DONE 2" ] && echo "$fb" | grep -q "No such file"; then ok 3
else bad 3 "'$sa' '$sb' '$fb'"; fi

# --- row 4: timeout -------------------------------------------------------------
id=$($C submit "sleep 100" 2)
sleep 4
s=$($C status "$id")
if [ "$s" = "$id KILLED TIMEOUT" ] && ! pgrep -xf "sleep 100" > /dev/null; then ok 4
else bad 4 "status='$s' pgrep='$(pgrep -xf 'sleep 100')'"; fi

# --- row 5: cancel a running job ------------------------------------------------
id=$($C submit "sleep 30" 60)
sleep 1
s1=$($C status "$id"); c=$($C cancel "$id"); s2=$($C status "$id")
if [ "$s1" = "$id RUNNING" ] && [ "$c" = "$id CANCELLED" ] && [ "$s2" = "$id CANCELLED" ] &&
   ! pgrep -xf "sleep 30" > /dev/null; then ok 5
else bad 5 "'$s1' '$c' '$s2'"; fi

# --- row 6: K=1, never more than one at once -----------------------------------
ids="$($C submit "sleep 3" 10) $($C submit "sleep 3" 10) $($C submit "sleep 3" 10)"
max=0; t0=$SECONDS; n_done=0
while [ $((SECONDS - t0)) -le 12 ]; do
    n=$(pgrep -xfc "sleep 3"); [ "$n" -gt $max ] && max=$n
    n_done=0
    for i in $ids; do [ "$($C status "$i")" = "$i DONE 0" ] && n_done=$((n_done + 1)); done
    [ $n_done -eq 3 ] && break
    sleep 0.5
done
if [ $n_done -eq 3 ] && [ $max -le 1 ]; then ok 6
else bad 6 "done=$n_done max_running=$max after $((SECONDS - t0))s"; fi

# --- row 7: eight clients in the same second ------------------------------------
rm -f $L/id7.*
t0=$(date +%s%N); pids=""
for i in 1 2 3 4 5 6 7 8; do
    $C submit "sleep 2" 10 > $L/id7.$i &
    pids="$pids $!"
done
wait $pids
ms=$((($(date +%s%N) - t0) / 1000000))
ids=$(cat $L/id7.*)
uniq_n=$(echo "$ids" | sort -u | grep -c .)
all=1
for i in $ids; do wait_status "$i" "$i DONE 0" 25 || all=0; done
if [ "$uniq_n" -eq 8 ] && [ $ms -le 2000 ] && [ $all -eq 1 ]; then ok 7
else bad 7 "distinct ids=$uniq_n in ${ms}ms, all done=$all"; fi

# --- row 8: a silent client does not block others ------------------------------
exec 3<> /dev/tcp/127.0.0.1/$P           # connects and says nothing, like nc
id=$(timeout 2 $C submit "echo x" 10)
exec 3>&-
if [[ $id == $TEAMID-* ]]; then ok 8; else bad 8 "no id within 2 s"; fi

# --- row 9: unknown id ------------------------------------------------------------
s=$($C status "$TEAMID-99999"); rc=$?
if [ "$s" = "$TEAMID-99999 UNKNOWN" ] && [ $rc -eq 2 ]; then ok 9
else bad 9 "'$s' exit $rc"; fi

# --- row 10: no zombies under the worker -----------------------------------------
sleep 1
z=$(ps -o pid,ppid,stat,comm --ppid $WPID | awk 'NR > 1 && $3 ~ /Z/')
if [ -z "$z" ]; then ok 10; else bad 10 "$z"; fi

# --- row 11: no descriptor leaks over 100 jobs -----------------------------------
fs1=$(ls /proc/$SPID/fd | wc -l); fw1=$(ls /proc/$WPID/fd | wc -l)
for i in $(seq 100); do last=$($C submit "echo hi" 10); done
wait_status "$last" "$last DONE 0" 60
sleep 0.5
fs2=$(ls /proc/$SPID/fd | wc -l); fw2=$(ls /proc/$WPID/fd | wc -l)
if [ "$fs1" -eq "$fs2" ] && [ "$fw1" -eq "$fw2" ]; then ok 11
else bad 11 "server $fs1 -> $fs2, worker $fw1 -> $fw2"; fi

# --- row 12: SIGTERM to worker, then to server -----------------------------------
id=$($C submit "sleep 30" 60)
sleep 1
kill -TERM $WPID
sleep 2
s=$($C status "$id")
wexit=0; exited $WPID && wexit=1
wait $WPID 2> /dev/null
kill -TERM $SPID
sexit=0
for i in $(seq 20); do exited $SPID && { sexit=1; break; }; sleep 0.1; done
wait $SPID 2> /dev/null
./server $P > $L/server2.log 2>&1 &
SPID=$!
sleep 0.5
if [ "$s" = "$id KILLED SIGNAL 9" ] && ! pgrep -xf "sleep 30" > /dev/null && [ $wexit -eq 1 ] &&
   [ $sexit -eq 1 ] && grep -q "listening on port $P" $L/server2.log &&
   ! grep -q "Address already in use" $L/server2.log; then ok 12
else bad 12 "status='$s' worker exited=$wexit server exited in 2s=$sexit; $(cat $L/server2.log)"; fi

# --- row 13 (Details 2): kill -9 the server, nothing is lost --------------------
kill -TERM $SPID; wait $SPID 2> /dev/null
rm -f jobs.log
./server $P > $L/server3.log 2>&1 &
SPID=$!
sleep 0.3
./worker 127.0.0.1 $P 1 > $L/worker3.log 2>&1 &
WPID=$!
sleep 0.3
A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
CC=$($C submit "echo c" 10)
sleep 1
kill -9 $SPID
kill -TERM $WPID 2> /dev/null
wait $SPID $WPID 2> /dev/null
./server $P > $L/server4.log 2>&1 &
SPID=$!
sleep 0.3
./worker 127.0.0.1 $P 1 > $L/worker4.log 2>&1 &
WPID=$!
sleep 12
sa=$($C status "$A"); sb=$($C status "$B"); sc=$($C status "$CC")
fa=$($C fetch "$A"); fc=$($C fetch "$CC")
D=$($C submit "echo d" 10)
if [ "$sa" = "$A DONE 0" ] && [ "$sb" = "$B DONE 0" ] && [ "$sc" = "$CC DONE 0" ] &&
   [ "$fa" = "a" ] && [ "$fc" = "c" ] && [ -n "$D" ] &&
   [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$CC" ]; then ok 13
else bad 13 "'$sa' '$sb' '$sc' fetch '$fa' '$fc' D='$D'"; fi

kill -TERM $WPID $SPID 2> /dev/null
wait $WPID $SPID 2> /dev/null
echo "passed $pass of 13, failed $fail"
[ $fail -eq 0 ]
