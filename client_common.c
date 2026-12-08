/*
 * client_common.c -- shared TCP client logic for trader and analyst.
 *
 *  - Connects to the server and auto-sends "JOIN <type> <username>".
 *  - Multiplexes stdin and the socket with a single select() loop.
 *  - Handles partial reads from the server with a line buffer.
 *  - Ctrl+D (stdin EOF) -> sends QUIT and exits.
 *  - Receiving "SERVER SHUTDOWN" -> exits reporting reason=shutdown.
 *  - Ctrl+C -> async-signal-safe flag, clean exit.
 */

#define _POSIX_C_SOURCE 200809L

#include "client_common.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define IN_BUF_SIZE   8192      /* server responses (REPORT) can be long */
#define STDIN_BUF_SIZE 1024

static volatile sig_atomic_t g_stop = 0;

static void on_sigint(int sig)
{
    (void)sig;
    g_stop = 1;
}

/* Send the whole buffer, handling partial writes and EINTR. */
static int write_all(int fd, const char *buf, size_t len)
{
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        sent += (size_t)n;
    }
    return 0;
}

int run_client(const char *type, const char *server_ip, int port,
               const char *username)
{
    char prefix[96];
    snprintf(prefix, sizeof(prefix), "[%s %s]", type, username);

    /* Ctrl+C should terminate the client cleanly (no SA_RESTART so that
     * a blocked select()/read() returns EINTR and the loop can exit). */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return 1; }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)port);
    if (inet_pton(AF_INET, server_ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        close(fd);
        return 1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(fd);
        return 1;
    }

    printf("%s CONNECTED server=%s:%d\n", prefix, server_ip, port);
    fflush(stdout);

    /* Automatic JOIN. */
    char join[128];
    snprintf(join, sizeof(join), "JOIN %s %s\n", type, username);
    if (write_all(fd, join, strlen(join)) < 0) {
        printf("%s DISCONNECTED reason=shutdown\n", prefix);
        fflush(stdout);
        close(fd);
        return 0;
    }
    printf("%s SENT JOIN\n", prefix);
    fflush(stdout);

    char   inbuf[IN_BUF_SIZE];
    size_t inlen = 0;
    char   stdbuf[STDIN_BUF_SIZE];
    size_t stdlen = 0;
    int    quitting = 0;

    while (!g_stop) {
        fd_set rset;
        FD_ZERO(&rset);
        FD_SET(STDIN_FILENO, &rset);
        FD_SET(fd, &rset);
        int maxfd = (fd > STDIN_FILENO) ? fd : STDIN_FILENO;

        int r = select(maxfd + 1, &rset, NULL, NULL, NULL);
        if (r < 0) {
            if (errno == EINTR)
                continue;           /* re-check g_stop */
            perror("select");
            break;
        }

        /* ---- data from the server ---- */
        if (FD_ISSET(fd, &rset)) {
            ssize_t n = recv(fd, inbuf + inlen, sizeof(inbuf) - 1 - inlen, 0);
            if (n == 0 || (n < 0 && errno != EINTR)) {
                if (!quitting) {
                    printf("%s DISCONNECTED reason=shutdown\n", prefix);
                    fflush(stdout);
                }
                break;
            }
            if (n > 0) {
                inlen += (size_t)n;
                size_t start = 0;
                for (size_t i = 0; i < inlen; i++) {
                    if (inbuf[i] != '\n')
                        continue;
                    inbuf[i] = '\0';
                    char *line = inbuf + start;
                    size_t L = strlen(line);
                    if (L > 0 && line[L - 1] == '\r')
                        line[L - 1] = '\0';

                    if (strcmp(line, "SERVER SHUTDOWN") == 0) {
                        printf("%s DISCONNECTED reason=shutdown\n", prefix);
                        fflush(stdout);
                        close(fd);
                        return 0;
                    }
                    printf("%s RECEIVED %s\n", prefix, line);
                    start = i + 1;
                }
                if (start > 0) {                /* keep the partial tail */
                    memmove(inbuf, inbuf + start, inlen - start);
                    inlen -= start;
                }
                if (inlen >= sizeof(inbuf) - 1)  /* pathological: no newline */
                    inlen = 0;
                fflush(stdout);
            }
        }

        /* ---- data from stdin ---- */
        if (FD_ISSET(STDIN_FILENO, &rset)) {
            ssize_t n = read(STDIN_FILENO, stdbuf + stdlen,
                             sizeof(stdbuf) - 1 - stdlen);
            if (n == 0) {                       /* Ctrl+D */
                write_all(fd, "QUIT\n", 5);
                quitting = 1;
                printf("%s DISCONNECTED reason=QUIT\n", prefix);
                fflush(stdout);
                break;
            }
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                perror("read");
                break;
            }
            stdlen += (size_t)n;
            size_t start = 0;
            for (size_t i = 0; i < stdlen; i++) {
                if (stdbuf[i] != '\n')
                    continue;
                stdbuf[i] = '\0';
                char *line = stdbuf + start;
                size_t L = strlen(line);
                if (L > 0 && line[L - 1] == '\r')
                    line[--L] = '\0';

                if (L > 0) {                    /* ignore blank lines */
                    char out[STDIN_BUF_SIZE + 2];
                    int  m = snprintf(out, sizeof(out), "%s\n", line);
                    if (m > 0)
                        write_all(fd, out, (size_t)m);
                    printf("%s SENT %s\n", prefix, line);
                    fflush(stdout);
                }
                start = i + 1;
            }
            if (start > 0) {
                memmove(stdbuf, stdbuf + start, stdlen - start);
                stdlen -= start;
            }
            if (stdlen >= sizeof(stdbuf) - 1)    /* over-long line: drop it */
                stdlen = 0;
        }
    }

    close(fd);
    return 0;
}
