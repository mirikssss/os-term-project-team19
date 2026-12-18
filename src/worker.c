/* worker.c - connects to the server, runs up to K jobs at once as child
 * processes, captures their output, enforces their time limit and reports
 * their exit status honestly.
 *
 * Single thread, one poll() loop over the server socket and every job's
 * output pipe, waking at least every 100 ms to reap children and check
 * deadlines. */
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>

#include "common.h"

enum { R_NONE, R_TIMEOUT, R_CANCEL };   /* why WE killed it: waitpid cannot tell */

typedef struct {
    int used;
    char id[32];
    pid_t pid;            /* the shell; also the id of the job's process group */
    int out;              /* read end of the output pipe, -1 once closed */
    int reaped, status;   /* from waitpid */
    long long deadline;   /* ms on the monotonic clock */
    int reason;
    char *buf;            /* captured output, at most OUT_MAX bytes */
    size_t len;
} wjob_t;

static volatile sig_atomic_t stop;

static void on_term(int sig)
{
    (void)sig;
    stop = 1;
}

static long long now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000;
}

/* The only place that forks. The child becomes its own process group, so
 * kill(-pid, SIGKILL) takes everything the job started; stdout and stderr
 * go into the same pipe, in the order the job wrote them. */
static int run_job(wjob_t *j, const char *id, int timeout, const char *cmd)
{
    int p[2];
    pid_t pid;

    if (pipe(p) < 0)
        return -1;
    pid = fork();
    if (pid < 0) {
        close(p[0]);
        close(p[1]);
        return -1;
    }
    if (pid == 0) {
        int nul = open("/dev/null", O_RDONLY);

        setpgid(0, 0);
        signal(SIGPIPE, SIG_DFL);      /* an ignored signal stays ignored across exec */
        if (nul >= 0) {
            dup2(nul, 0);
            close(nul);
        }
        dup2(p[1], 1);
        dup2(p[1], 2);
        close(p[0]);
        close(p[1]);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }
    setpgid(pid, pid);   /* here too: kill(-pid) must work even before the child runs */
    close(p[1]);
    set_cloexec(p[0]);
    fcntl(p[0], F_SETFL, O_NONBLOCK);

    memset(j, 0, sizeof *j);
    j->used = 1;
    snprintf(j->id, sizeof j->id, "%s", id);
    j->pid = pid;
    j->out = p[0];
    j->deadline = now_ms() + timeout * 1000LL;
    j->reason = R_NONE;
    return 0;
}

/* Read what the pipe has now. Bytes past OUT_MAX are read and thrown away,
 * so the job never blocks on a full pipe. Closes the pipe at its end. */
static void drain(wjob_t *j)
{
    char tmp[8192];

    while (j->out >= 0) {
        ssize_t n = read(j->out, tmp, sizeof tmp);

        if (n > 0) {
            size_t take = (size_t)n;

            if (take > OUT_MAX - j->len)
                take = OUT_MAX - j->len;
            if (take > 0) {
                char *nb = realloc(j->buf, j->len + take);
                if (nb) {
                    memcpy(nb + j->len, tmp, take);
                    j->buf = nb;
                    j->len += take;
                }
            }
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && errno == EAGAIN)
            return;                    /* nothing more for now */
        close(j->out);                 /* end of file, or an error */
        j->out = -1;
    }
}

/* The job is reaped: collect the last output, kill what it left behind,
 * send RESULT <id> <length> <state>\n<output>. Best effort when the
 * server is gone (fd = -1). */
static void finish(int fd, wjob_t *j)
{
    char state[64], hdr[160];
    int n;

    drain(j);
    if (j->out >= 0) {                 /* a background child still holds the pipe */
        close(j->out);
        j->out = -1;
    }
    kill(-j->pid, SIGKILL);            /* leftovers of the group; ESRCH when none */

    if (j->reason == R_TIMEOUT)
        strcpy(state, "KILLED TIMEOUT");
    else if (j->reason == R_CANCEL)
        strcpy(state, "CANCELLED");
    else if (WIFEXITED(j->status))
        snprintf(state, sizeof state, "DONE %d", WEXITSTATUS(j->status));
    else if (WIFSIGNALED(j->status))
        snprintf(state, sizeof state, "KILLED SIGNAL %d", WTERMSIG(j->status));
    else
        strcpy(state, "KILLED SIGNAL 0");

    printf("worker: %s %s (%zu bytes of output)\n", j->id, state, j->len);
    if (fd >= 0) {
        n = snprintf(hdr, sizeof hdr, "RESULT %s %zu %s\n", j->id, j->len, state);
        if (write_all(fd, hdr, (size_t)n) == 0)
            write_all(fd, j->buf, j->len);
    }
    free(j->buf);
    memset(j, 0, sizeof *j);
}

/* One line from the server: RUN <id> <timeout> <command> or KILL <id>. */
static void handle(int fd, char *line, wjob_t *jobs, int k)
{
    char id[32];
    int timeout, off = 0, i;

    if (sscanf(line, "RUN %31s %d %n", id, &timeout, &off) == 2 && off > 0) {
        for (i = 0; i < k && jobs[i].used; i++)
            ;
        if (i == k) {                  /* the server counts slots, so this is a bug */
            printf("worker: no free slot for %s\n", id);
            return;
        }
        if (run_job(&jobs[i], id, timeout, line + off) != 0) {
            char msg[96];
            int n = snprintf(msg, sizeof msg, "RESULT %s 0 DONE 127\n", id);

            printf("worker: cannot start %s: %s\n", id, strerror(errno));
            write_all(fd, msg, (size_t)n);
            return;
        }
        printf("worker: started %s pid %d timeout %ds: %s\n", id, (int)jobs[i].pid, timeout, line + off);
    } else if (sscanf(line, "KILL %31s", id) == 1) {
        for (i = 0; i < k; i++) {
            if (jobs[i].used && !jobs[i].reaped && strcmp(jobs[i].id, id) == 0) {
                kill(-jobs[i].pid, SIGKILL);
                if (jobs[i].reason == R_NONE)
                    jobs[i].reason = R_CANCEL;
                printf("worker: cancelled %s\n", id);
            }
        }
    }
}

/* Reap every child that has ended; no zombies. */
static void reap(wjob_t *jobs, int k)
{
    pid_t p;
    int st, i;

    while ((p = waitpid(-1, &st, WNOHANG)) > 0) {
        for (i = 0; i < k; i++) {
            if (jobs[i].used && jobs[i].pid == p) {
                jobs[i].reaped = 1;
                jobs[i].status = st;
            }
        }
    }
}

int main(int argc, char **argv)
{
    struct sigaction sa;
    struct pollfd *pf;
    wjob_t *jobs;
    int *map, fd, k = 1, i;
    char hello[32], line[MSG_LINE];

    if (argc < 3 || argc > 4 || (argc == 4 && parse_int(argv[3], 1, 1024, &k) != 0)) {
        fprintf(stderr, "usage: ./worker <server-host> <server-port> [K]\n");
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term;           /* no SA_RESTART: poll() wakes up at once */
    sigaction(SIGTERM, &sa, NULL);

    fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 1;
    }
    snprintf(hello, sizeof hello, "HELLO %d\n", k);
    write_all(fd, hello, strlen(hello));
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], k);

    jobs = calloc((size_t)k, sizeof *jobs);
    pf = calloc((size_t)k + 1, sizeof *pf);
    map = calloc((size_t)k + 1, sizeof *map);
    if (!jobs || !pf || !map) {
        fprintf(stderr, "worker: out of memory\n");
        return 1;
    }

    while (!stop) {
        int n = 0, r;
        long long now;

        pf[n].fd = fd;
        pf[n].events = POLLIN;
        n++;
        for (i = 0; i < k; i++) {
            if (jobs[i].used && jobs[i].out >= 0) {
                pf[n].fd = jobs[i].out;
                pf[n].events = POLLIN;
                map[n] = i;
                n++;
            }
        }
        r = poll(pf, (nfds_t)n, 100);
        if (r > 0 && pf[0].revents) {
            if (read_line(fd, line, sizeof line) < 0) {
                printf("worker: the server closed the connection\n");
                close(fd);
                fd = -1;
                break;
            }
            handle(fd, line, jobs, k);
        }
        for (i = 1; r > 0 && i < n; i++)
            if (pf[i].revents)
                drain(&jobs[map[i]]);

        reap(jobs, k);
        now = now_ms();
        for (i = 0; i < k; i++) {
            if (!jobs[i].used)
                continue;
            if (!jobs[i].reaped && jobs[i].reason == R_NONE && now >= jobs[i].deadline) {
                kill(-jobs[i].pid, SIGKILL);
                jobs[i].reason = R_TIMEOUT;
                printf("worker: %s over its time limit, killed\n", jobs[i].id);
            }
            if (jobs[i].reaped)
                finish(fd, &jobs[i]);
        }
    }

    /* SIGTERM or the server is gone: kill every job, reap it, report it
     * (KILLED SIGNAL 9), and only then exit. */
    for (i = 0; i < k; i++) {
        if (!jobs[i].used)
            continue;
        if (!jobs[i].reaped) {
            kill(-jobs[i].pid, SIGKILL);
            while (waitpid(jobs[i].pid, &jobs[i].status, 0) < 0 && errno == EINTR)
                ;
            jobs[i].reaped = 1;
        }
        finish(fd, &jobs[i]);
    }
    if (fd >= 0)
        close(fd);
    printf("worker: exiting\n");
    return 0;
}
