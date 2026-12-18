/* client.c - one request, one answer, exit.
 *   ./client <host> <port> submit "<command>" <timeout> [priority]
 *   ./client <host> <port> status|cancel|fetch <id>
 * The server answers "<exit code> <text>\n"; the client prints the text and
 * exits with the code. A successful fetch answers "0 <length>\n" and the bytes. */
#include "common.h"

static int usage(void)
{
    fprintf(stderr, "usage: ./client <host> <port> submit \"<command>\" <timeout> [priority]\n"
                    "       ./client <host> <port> status|cancel|fetch <id>\n");
    return 1;
}

int main(int argc, char **argv)
{
    char req[MSG_LINE + 64], line[MSG_LINE], buf[65536];
    const char *verb, *text;
    int fd, code, off = 0, fetch;

    if (argc < 5)
        return usage();
    verb = argv[3];
    fetch = strcmp(verb, "fetch") == 0;

    if (strcmp(verb, "submit") == 0) {
        int timeout, prio = 0;

        if ((argc != 6 && argc != 7) || parse_int(argv[5], 1, 1000000000, &timeout) != 0 ||
            (argc == 7 && parse_int(argv[6], 0, 9, &prio) != 0))
            return usage();
        if (argv[4][0] == '\0' || strchr(argv[4], '\n') || strlen(argv[4]) > CMD_MAX) {
            fprintf(stderr, "client: the command must be one non-empty line of at most %d bytes\n", CMD_MAX);
            return 1;
        }
        snprintf(req, sizeof req, "SUBMIT %d %d %s\n", timeout, prio, argv[4]);
    } else if ((strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 || fetch) && argc == 5) {
        if (argv[4][0] == '\0' || strpbrk(argv[4], " \t\n") || strlen(argv[4]) > 60)
            return usage();
        snprintf(req, sizeof req, "%s %s\n",
                 fetch ? "FETCH" : verb[0] == 's' ? "STATUS" : "CANCEL", argv[4]);
    } else {
        return usage();
    }

    fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    if (write_all(fd, req, strlen(req)) != 0 || read_line(fd, line, sizeof line) < 0 ||
        sscanf(line, "%d %n", &code, &off) != 1 || off == 0) {
        fprintf(stderr, "client: no answer from %s:%s\n", argv[1], argv[2]);
        return 1;
    }
    text = line + off;

    if (fetch && code == 0) {
        long left = atol(text);

        while (left > 0) {
            size_t want = left < (long)sizeof buf ? (size_t)left : sizeof buf;
            ssize_t n = read(fd, buf, want);

            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0) {
                fprintf(stderr, "client: output cut short by %ld bytes\n", left);
                return 1;
            }
            if (write_all(1, buf, (size_t)n) != 0)
                return 1;
            left -= n;
        }
        close(fd);
        return 0;
    }
    close(fd);
    /* NOT FINISHED (fetch) and server errors go to standard error */
    fprintf((fetch && code == 1) || strncmp(text, "ERR", 3) == 0 ? stderr : stdout, "%s\n", text);
    return code;
}
