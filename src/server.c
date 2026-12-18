/* server.c - keeps the job table, picks the next job (the policy),
 * sends jobs to workers, and journals every change (Part 2).
 *
 * One thread per connection. The first line tells who connected:
 * "HELLO <K>" is a worker, anything else is one client request.
 * One mutex guards the whole table; the journal line is written and
 * applied under it, so the order of lines in jobs.log is the order of changes. */
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <sys/stat.h>
#include <time.h>

#include "common.h"
#include "journal.h"

#define MAX_WORKERS 64
#define AGING_SEC 10     /* a waiting job gains +1 priority every AGING_SEC seconds */

typedef struct {
    int used;
    int timeout, prio;
    char *cmd;
    char state[64];      /* QUEUED, RUNNING, DONE 0, KILLED TIMEOUT, KILLED SIGNAL 9, CANCELLED */
    time_t queued_at;    /* when it last became QUEUED: the start of its wait */
    int worker;          /* index in workers[] while a worker holds it, else -1 */
} job_t;

typedef struct {
    int fd, k, busy, alive;
} worker_t;

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;   /* guards all below */
static job_t *jobs;          /* jobs[n] is T<TEAM>-n; slot 0 unused */
static int njobs;            /* capacity of jobs[] */
static int next_num = 1;     /* the next id; never issued twice, also after a restart */
static worker_t workers[MAX_WORKERS];
static int jfd = -1;         /* jobs.log, open for appending */
static int lfd = -1;         /* listening socket */

static int is_final(const char *st)
{
    return strcmp(st, "QUEUED") != 0 && strcmp(st, "RUNNING") != 0;
}

/* The job with number num. grow=1 makes room for a new one. */
static job_t *job_at(int num, int grow)
{
    if (num < 1)
        return NULL;
    if (num >= njobs) {
        int cap = njobs ? njobs : 64;
        job_t *p;

        if (!grow)
            return NULL;
        while (cap <= num)
            cap *= 2;
        p = realloc(jobs, (size_t)cap * sizeof *p);
        if (!p)
            return NULL;
        memset(p + njobs, 0, (size_t)(cap - njobs) * sizeof *p);
        jobs = p;
        njobs = cap;
    }
    if (!grow && !jobs[num].used)
        return NULL;
    return &jobs[num];
}

/* "T12-7" -> 7, or -1 when the id is not one this server could have issued. */
static int parse_id(const char *id)
{
    int team, num;
    char extra;

    if (sscanf(id, "T%d-%d%c", &team, &num, &extra) != 2 || team != TEAM)
        return -1;
    return num;
}

/* Change the table from one journal line. Used at start (replay) and after
 * every journal_append. Never writes the journal. Unknown lines are skipped.
 *   SUBMIT T12-7 <timeout> <priority> <command>
 *   STATE T12-7 <state words> */
static void apply(const char *line)
{
    int num, timeout, prio, off = 0;
    job_t *j;

    if (sscanf(line, "SUBMIT T%*d-%d %d %d %n", &num, &timeout, &prio, &off) == 3 && off > 0) {
        if (!(j = job_at(num, 1)))
            return;
        free(j->cmd);
        j->used = 1;
        j->timeout = timeout;
        j->prio = prio;
        j->cmd = strdup(line + off);
        strcpy(j->state, "QUEUED");
        j->queued_at = time(NULL);
        j->worker = -1;
        if (num >= next_num)
            next_num = num + 1;
    } else if (sscanf(line, "STATE T%*d-%d %n", &num, &off) == 1 && off > 0) {
        if (!(j = job_at(num, 0)))
            return;
        snprintf(j->state, sizeof j->state, "%s", line + off);
        if (strcmp(j->state, "QUEUED") == 0)
            j->queued_at = time(NULL);
    }
}

/* THE function that changes a job's state: journal first, then the table.
 * Call with mu held. Returns 0, or -1 when the line did not reach the disk
 * (then nothing changed). */
static int set_state(int num, const char *st)
{
    char line[JOURNAL_LINE];

    snprintf(line, sizeof line, "STATE T%d-%d %s", TEAM, num, st);
    if (journal_append(jfd, line) != 0) {
        printf("server: journal write failed: %s\n", line);
        return -1;
    }
    apply(line);
    printf("server: job T%d-%d %s\n", TEAM, num, st);
    return 0;
}

/* The policy: priority with aging.
 * effective = priority + seconds waited / AGING_SEC; the highest goes first,
 * a tie goes to the oldest id. With no priorities given this is FIFO.
 * ponytail: O(jobs) scan per pick; a heap if the table grows to many thousands. */
static int pick_next(time_t now, int *eff_out)
{
    int best = -1, best_eff = -1, n;

    for (n = 1; n < next_num && n < njobs; n++) {
        job_t *j = &jobs[n];
        int eff;

        if (!j->used || strcmp(j->state, "QUEUED") != 0)
            continue;
        eff = j->prio + (int)((now - j->queued_at) / AGING_SEC);
        if (eff > best_eff) {
            best = n;
            best_eff = eff;
        }
    }
    *eff_out = best_eff;
    return best;
}

/* Fill every free worker slot. Call with mu held. */
static void dispatch(void)
{
    time_t now = time(NULL);
    int w;

    for (w = 0; w < MAX_WORKERS; w++) {
        while (workers[w].alive && workers[w].busy < workers[w].k) {
            char msg[MSG_LINE + 64];
            int eff, len, n = pick_next(now, &eff);
            job_t *j;

            if (n < 0)
                return;
            j = &jobs[n];
            if (set_state(n, "RUNNING") != 0)
                return;
            j->worker = w;
            workers[w].busy++;
            printf("server: dispatch T%d-%d prio=%d waited=%lds eff=%d -> worker %d (%d/%d busy)\n",
                   TEAM, n, j->prio, (long)(now - j->queued_at), eff, w,
                   workers[w].busy, workers[w].k);
            len = snprintf(msg, sizeof msg, "RUN T%d-%d %d %s\n", TEAM, n, j->timeout, j->cmd);
            /* if this fails, the worker's thread sees the end of the stream and requeues */
            write_all(workers[w].fd, msg, (size_t)len);
        }
    }
}

/* A finished job's output goes to out/<id> and reaches the disk
 * before the job is journalled as finished. */
static void save_output(int num, const char *buf, size_t len)
{
    char path[64];
    int fd;

    snprintf(path, sizeof path, "out/T%d-%d", TEAM, num);
    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        printf("server: cannot write %s: %s\n", path, strerror(errno));
        return;
    }
    if (write_all(fd, buf, len) != 0 || fsync(fd) != 0)
        printf("server: cannot write %s: %s\n", path, strerror(errno));
    close(fd);
}

static void serve_worker(int fd, int k)
{
    char line[MSG_LINE];
    int w, n;

    pthread_mutex_lock(&mu);
    for (w = 0; w < MAX_WORKERS && workers[w].alive; w++)
        ;
    if (w == MAX_WORKERS) {
        pthread_mutex_unlock(&mu);
        printf("server: too many workers, refused one\n");
        close(fd);
        return;
    }
    workers[w].fd = fd;
    workers[w].k = k;
    workers[w].busy = 0;
    workers[w].alive = 1;
    printf("server: worker %d connected, K=%d\n", w, k);
    dispatch();
    pthread_mutex_unlock(&mu);

    /* RESULT T12-7 <length> <state words>\n then <length> bytes of output */
    while (read_line(fd, line, sizeof line) >= 0) {
        int num, len, off = 0;
        char *buf;
        job_t *j;

        if (sscanf(line, "RESULT T%*d-%d %d %n", &num, &len, &off) != 2 || off == 0 ||
            len < 0 || len > OUT_MAX) {
            printf("server: worker %d sent a bad line, dropping it: %.80s\n", w, line);
            break;
        }
        buf = malloc(len ? (size_t)len : 1);
        if (!buf || read_full(fd, buf, (size_t)len) != 0) {
            free(buf);
            break;
        }
        pthread_mutex_lock(&mu);
        j = job_at(num, 0);
        if (j && j->worker == w) {
            save_output(num, buf, (size_t)len);
            if (strcmp(j->state, "RUNNING") == 0)   /* a cancelled job keeps CANCELLED */
                set_state(num, line + off);
            j->worker = -1;
            workers[w].busy--;
            dispatch();
        }
        pthread_mutex_unlock(&mu);
        free(buf);
    }

    /* The worker is gone. What it was running goes back to the queue. */
    pthread_mutex_lock(&mu);
    workers[w].alive = 0;
    close(fd);
    printf("server: worker %d disconnected\n", w);
    for (n = 1; n < next_num && n < njobs; n++) {
        if (!jobs[n].used || jobs[n].worker != w)
            continue;
        jobs[n].worker = -1;
        if (strcmp(jobs[n].state, "RUNNING") == 0)
            set_state(n, "QUEUED");
    }
    dispatch();
    pthread_mutex_unlock(&mu);
}

/* Send "<exit code> <text>\n": the client prints the text and exits with the code. */
static void reply(int fd, int code, const char *fmt, ...)
{
    char text[MSG_LINE], line[MSG_LINE + 16];
    va_list ap;
    int n;

    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);
    n = snprintf(line, sizeof line, "%d %s\n", code, text);
    write_all(fd, line, (size_t)n);
}

/* Send a finished job's output: "0 <length>\n" then the bytes. */
static void send_output(int fd, int num)
{
    char path[64], *buf = NULL;
    struct stat sb;
    size_t len = 0;
    int f;

    snprintf(path, sizeof path, "out/T%d-%d", TEAM, num);
    f = open(path, O_RDONLY | O_CLOEXEC);
    if (f >= 0 && fstat(f, &sb) == 0 && sb.st_size > 0) {
        len = (size_t)sb.st_size > OUT_MAX ? OUT_MAX : (size_t)sb.st_size;
        buf = malloc(len);
        if (!buf || read_full(f, buf, len) != 0)
            len = 0;
    }
    if (f >= 0)
        close(f);
    reply(fd, 0, "%zu", len);
    write_all(fd, buf, len);
    free(buf);
}

static void serve_client(int fd, const char *line)
{
    char verb[16], id[64], jl[JOURNAL_LINE];
    int num, timeout, prio, off = 0, w;
    job_t *j;

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        if (sscanf(line, "SUBMIT %d %d %n", &timeout, &prio, &off) != 2 || off == 0 ||
            timeout < 1 || prio < 0 || prio > 9 || line[off] == '\0' ||
            strlen(line + off) > CMD_MAX) {
            reply(fd, 1, "ERR bad submit");
            return;
        }
        pthread_mutex_lock(&mu);
        num = next_num;
        snprintf(jl, sizeof jl, "SUBMIT T%d-%d %d %d %s", TEAM, num, timeout, prio, line + off);
        if (journal_append(jfd, jl) != 0) {           /* write first ... */
            pthread_mutex_unlock(&mu);
            printf("server: journal write failed, job not accepted\n");
            reply(fd, 1, "ERR journal write failed");
            return;
        }
        apply(jl);
        printf("server: job T%d-%d accepted: %s\n", TEAM, num, line + off);
        dispatch();
        pthread_mutex_unlock(&mu);
        reply(fd, 0, "T%d-%d", TEAM, num);            /* ... then answer */
        return;
    }

    if (sscanf(line, "%15s %63s", verb, id) != 2) {
        reply(fd, 1, "ERR bad request");
        return;
    }
    pthread_mutex_lock(&mu);
    num = parse_id(id);
    j = num > 0 ? job_at(num, 0) : NULL;
    if (!j) {
        pthread_mutex_unlock(&mu);
        reply(fd, 2, "%s UNKNOWN", id);
        return;
    }
    if (strcmp(verb, "STATUS") == 0) {
        reply(fd, 0, "%s %s", id, j->state);
    } else if (strcmp(verb, "CANCEL") == 0) {
        if (is_final(j->state)) {
            reply(fd, 1, "%s ALREADY FINISHED", id);
        } else {
            int running = strcmp(j->state, "RUNNING") == 0;

            w = j->worker;
            if (set_state(num, "CANCELLED") != 0) {
                reply(fd, 1, "ERR journal write failed");
            } else {
                if (running && w >= 0) {          /* only the worker can kill it */
                    char msg[96];
                    int n = snprintf(msg, sizeof msg, "KILL T%d-%d\n", TEAM, num);
                    write_all(workers[w].fd, msg, (size_t)n);
                }
                reply(fd, 0, "%s CANCELLED", id);
            }
        }
    } else if (strcmp(verb, "FETCH") == 0) {
        if (!is_final(j->state)) {
            reply(fd, 1, "%s NOT FINISHED", id);
        } else {
            pthread_mutex_unlock(&mu);
            send_output(fd, num);      /* out/<id> never changes once the job is final */
            return;
        }
    } else {
        reply(fd, 1, "ERR unknown verb %s", verb);
    }
    pthread_mutex_unlock(&mu);
}

static void *conn_thread(void *arg)
{
    int fd = (int)(intptr_t)arg, k;
    char line[MSG_LINE];

    if (read_line(fd, line, sizeof line) >= 0) {
        if (sscanf(line, "HELLO %d", &k) == 1 && k >= 1) {
            serve_worker(fd, k);       /* closes fd */
            return NULL;
        }
        printf("server: client request: %.100s\n", line);
        serve_client(fd, line);
    }
    close(fd);
    return NULL;
}

/* SIGTERM: print a line, close the listening socket, exit. All of it is
 * async-signal-safe; every journal line is already on the disk. */
static void on_term(int sig)
{
    static const char msg[] = "server: SIGTERM, shutting down\n";

    (void)sig;
    if (write(1, msg, sizeof msg - 1) < 0) {
        /* nothing to do: we exit anyway */
    }
    close(lfd);
    _exit(0);
}

int main(int argc, char **argv)
{
    char line[JOURNAL_LINE];
    struct sigaction sa;
    int port, r, n, replayed = 0;

    if (argc != 2 || parse_int(argv[1], 1, 65535, &port) != 0) {
        fprintf(stderr, "usage: ./server <port>\n");
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);          /* a dead peer is an error code, not a death */
    mkdir("out", 0755);

    /* Part 2: replay the journal, then every RUNNING job goes back to QUEUED
     * (the worker that ran it was stopped together with the old server). */
    r = journal_read_open("jobs.log");
    while (journal_next(r, line, sizeof line) == 1) {
        apply(line);
        replayed++;
    }
    journal_read_close(r);
    for (n = 1; n < next_num && n < njobs; n++) {
        if (jobs[n].used && strcmp(jobs[n].state, "RUNNING") == 0) {
            strcpy(jobs[n].state, "QUEUED");
            jobs[n].queued_at = time(NULL);
        }
    }
    jfd = journal_open("jobs.log");
    if (jfd < 0) {
        fprintf(stderr, "server: cannot open jobs.log: %s\n", strerror(errno));
        return 1;
    }
    set_cloexec(jfd);

    lfd = listen_on(port);
    if (lfd < 0) {
        fprintf(stderr, "server: cannot listen on port %d: %s\n", port, strerror(errno));
        return 1;
    }
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term;
    sigaction(SIGTERM, &sa, NULL);

    printf("server: listening on port %d\n", port);
    if (replayed)
        printf("server: journal replayed, %d lines, next id T%d-%d\n", replayed, TEAM, next_num);

    for (;;) {
        pthread_t t;
        int fd = accept(lfd, NULL, NULL);

        if (fd < 0) {
            if (errno == EMFILE || errno == ENFILE)
                usleep(100000);
            continue;
        }
        set_cloexec(fd);
        if (pthread_create(&t, NULL, conn_thread, (void *)(intptr_t)fd) != 0) {
            close(fd);
            continue;
        }
        pthread_detach(t);
    }
}
