/*
 * ticker.c -- UDP ticker client.
 *
 * Usage: ./ticker <udp_port>
 *
 * Binds to <udp_port> and prints every PRICE_UPDATE broadcast received
 * from the server. It never sends anything. Exits on Ctrl+C.
 *
 * Multiple tickers can run on the same host/port: SO_REUSEADDR lets them
 * share the port and each receives a copy of the broadcast datagrams.
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define UDP_BUF_SIZE 2048

static volatile sig_atomic_t g_stop = 0;

static void on_sigint(int sig)
{
    (void)sig;
    g_stop = 1;
}

int main(int argc, char **argv)
{
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <udp_port>\n", argv[0]);
        return 1;
    }

    int port = atoi(argv[1]);
    if (port < 1024 || port > 65535) {
        fprintf(stderr, "Invalid UDP port '%s' (must be 1024-65535)\n", argv[1]);
        return 1;
    }

    /* Ctrl+C: async-signal-safe flag, no SA_RESTART so recvfrom returns EINTR. */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);

    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) { perror("socket"); return 1; }

    int yes = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0)
        perror("setsockopt(SO_REUSEADDR)");        /* non-fatal */
    if (setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes)) < 0)
        perror("setsockopt(SO_BROADCAST)");        /* non-fatal */

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons((uint16_t)port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return 1;
    }

    printf("[TICKER] LISTENING udp_port=%d\n", port);
    fflush(stdout);

    char buf[UDP_BUF_SIZE];
    while (!g_stop) {
        ssize_t n = recvfrom(fd, buf, sizeof(buf) - 1, 0, NULL, NULL);
        if (n < 0) {
            if (errno == EINTR)
                continue;                          /* Ctrl+C -> g_stop */
            perror("recvfrom");
            break;
        }
        buf[n] = '\0';
        while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r'))
            buf[--n] = '\0';
        printf("[TICKER] RECEIVED %s\n", buf);
        fflush(stdout);
    }

    close(fd);
    return 0;
}
