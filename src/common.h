/* common.h - small helpers shared by server, worker and client. */
#ifndef COMMON_H
#define COMMON_H

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#ifndef TEAM
#define TEAM 19                  /* job ids are T<TEAM>-<n>; set in Makefile */
#endif

#define MSG_LINE 4096            /* longest protocol line, with its '\n' */
#define CMD_MAX 4000             /* longest command: SUBMIT line must fit JOURNAL_LINE */
#define OUT_MAX (1024 * 1024)    /* fetch returns at most the first 1 MiB of output */

/* Write all n bytes. Returns 0, or -1 on error. */
static inline int write_all(int fd, const void *buf, size_t n)
{
    const char *p = buf;

    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return -1;
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* Read exactly n bytes. Returns 0, or -1 on error or early end. */
static inline int read_full(int fd, void *buf, size_t n)
{
    char *p = buf;

    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return -1;
        p += r;
        n -= (size_t)r;
    }
    return 0;
}

/* Read one line ending in '\n' into buf (the '\n' is dropped).
 * One write is not one read, so read byte by byte until '\n'.
 * A longer line is cut to size-1 bytes but read to its end.
 * Returns the length, or -1 at end of stream or on error. */
static inline int read_line(int fd, char *buf, int size)
{
    int n = 0;
    char c;

    for (;;) {
        ssize_t r = read(fd, &c, 1);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return -1;
        if (c == '\n')
            break;
        if (n < size - 1)
            buf[n++] = c;
    }
    buf[n] = '\0';
    return n;
}

static inline void set_cloexec(int fd)
{
    fcntl(fd, F_SETFD, FD_CLOEXEC);
}

/* TCP connect to host:port. Returns a descriptor, or -1. */
static inline int connect_to(const char *host, const char *port)
{
    struct addrinfo hints, *res, *a;
    int fd = -1;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0)
        return -1;
    for (a = res; a; a = a->ai_next) {
        fd = socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, a->ai_addr, a->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0)
        set_cloexec(fd);
    return fd;
}

/* Listen on TCP port on all interfaces. Returns a descriptor, or -1. */
static inline int listen_on(int port)
{
    struct sockaddr_in sa;
    int one = 1;
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0)
        return -1;
    /* a new server on the same port starts at once after the old one exits */
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_ANY);
    sa.sin_port = htons((unsigned short)port);
    if (bind(fd, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(fd, 64) < 0) {
        close(fd);
        return -1;
    }
    set_cloexec(fd);
    return fd;
}

/* Parse a whole decimal integer in [lo, hi]. Returns 0, or -1. */
static inline int parse_int(const char *s, int lo, int hi, int *out)
{
    char *end;
    long v;

    errno = 0;
    v = strtol(s, &end, 10);
    if (errno || end == s || *end != '\0' || v < lo || v > hi)
        return -1;
    *out = (int)v;
    return 0;
}

#endif
