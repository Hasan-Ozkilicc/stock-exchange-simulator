/*
 * ServerTrd.c -- Concurrent Stock Exchange Simulator (server)
 * CSE 344 System Programming Term Project
 *
 * Single-threaded TCP + UDP exchange server.
 *
 *  - One select() loop multiplexes the TCP listening socket, every
 *    connected TCP client (traders and analysts) and the UDP socket.
 *  - Prices change on every BUY/SELL; the new price table is broadcast
 *    over UDP to ticker clients after every trade AND every 5 seconds.
 *  - The 5-second timer is implemented purely by recomputing the
 *    select() timeout from clock_gettime() -- no sleep(), no threads.
 *  - Partial reads are handled with a per-client line buffer; partial
 *    writes are handled by write_all().
 *  - SIGINT sets an async-signal-safe flag; the main loop then notifies
 *    every client, closes all descriptors and exits cleanly.
 *
 * Usage:
 *   ./ServerTrd -p <tcp_port> -u <udp_port> -s <stocks.txt> -l <logfile>
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <ctype.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define MAX_CLIENTS     64      /* well above the required 10 simultaneous */
#define MAX_STOCKS      256
#define LINE_MAX_LEN    512     /* maximum incoming line length (protocol) */
#define USERNAME_LEN    32
#define TYPE_LEN        16
#define SYMBOL_LEN      16      /* symbols are <= 8 chars, this is generous */
#define RESP_BUF_SIZE   8192    /* big enough for a full REPORT / broadcast */
#define BROADCAST_SEC   5       /* periodic broadcast interval in seconds   */

/* ------------------------------------------------------------------ */
/* Data types                                                          */
/* ------------------------------------------------------------------ */

typedef struct {
    char   symbol[SYMBOL_LEN];
    double price;
} stock_t;

typedef struct {
    int  fd;                       /* -1 means the slot is free            */
    char username[USERNAME_LEN];
    char type[TYPE_LEN];           /* "TRADER" or "ANALYST"                */
    int  joined;                   /* 1 after a successful JOIN            */
    char line_buf[LINE_MAX_LEN];   /* partial-read buffer                  */
    int  buf_len;                  /* bytes currently in line_buf          */
    int  discarding;               /* 1 while skipping an over-long line   */
    int  holdings[MAX_STOCKS];     /* portfolio: shares per stock index    */
    char ip[INET_ADDRSTRLEN];
} client_t;

/* ------------------------------------------------------------------ */
/* Globals                                                             */
/* ------------------------------------------------------------------ */

static volatile sig_atomic_t g_shutdown = 0;

static stock_t  g_stocks[MAX_STOCKS];
static int      g_num_stocks = 0;
static client_t g_clients[MAX_CLIENTS];
static FILE    *g_logfp = NULL;
static int      g_udp_fd = -1;
static struct sockaddr_in g_bcast_addr;   /* 255.255.255.255:udp_port */

/* ------------------------------------------------------------------ */
/* Signal handling                                                     */
/* ------------------------------------------------------------------ */

static void on_sigint(int sig)
{
    (void)sig;
    g_shutdown = 1;             /* only an async-signal-safe assignment */
}

/* ------------------------------------------------------------------ */
/* Logging: every line goes to stdout AND the log file simultaneously  */
/* ------------------------------------------------------------------ */

static void server_log(const char *fmt, ...)
{
    char msg[RESP_BUF_SIZE];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);

    fprintf(stdout, "[SERVER] %s\n", msg);
    fflush(stdout);
    if (g_logfp) {
        fprintf(g_logfp, "[SERVER] %s\n", msg);
        fflush(g_logfp);
    }
}

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s -p <tcp_port> -u <udp_port> -s <stocks.txt> -l <logfile>\n"
            "  -p  TCP port for trader/analyst connections (>= 1024)\n"
            "  -u  UDP port for ticker broadcast            (>= 1024)\n"
            "  -s  path to the stock list file (must exist and be readable)\n"
            "  -l  path to the server log output file\n",
            prog);
}

/* ------------------------------------------------------------------ */
/* Stock helpers                                                       */
/* ------------------------------------------------------------------ */

/* A valid symbol is 1..8 uppercase letters/digits. */
static int valid_symbol(const char *s)
{
    size_t len = strlen(s);
    if (len < 1 || len > 8)
        return 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char ch = (unsigned char)s[i];
        if (!((ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')))
            return 0;
    }
    return 1;
}

static int find_stock(const char *symbol)
{
    for (int i = 0; i < g_num_stocks; i++)
        if (strcmp(g_stocks[i].symbol, symbol) == 0)
            return i;
    return -1;
}

/* Load "<symbol> <initial_price>" lines; invalid lines are skipped. */
static int load_stocks(const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return -1;

    char line[256];
    while (fgets(line, sizeof(line), f) && g_num_stocks < MAX_STOCKS) {
        char   sym[64];
        double price;
        if (sscanf(line, "%63s %lf", sym, &price) != 2)
            continue;                       /* malformed line -> skip       */
        if (!valid_symbol(sym) || price <= 0.0)
            continue;                       /* invalid symbol/price -> skip */
        if (find_stock(sym) >= 0)
            continue;                       /* duplicate symbol -> skip     */
        strncpy(g_stocks[g_num_stocks].symbol, sym, SYMBOL_LEN - 1);
        g_stocks[g_num_stocks].symbol[SYMBOL_LEN - 1] = '\0';
        g_stocks[g_num_stocks].price = price;
        g_num_stocks++;
    }
    fclose(f);
    return g_num_stocks;
}

/* ------------------------------------------------------------------ */
/* Client table helpers                                                */
/* ------------------------------------------------------------------ */

static void clients_init(void)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
        g_clients[i].fd = -1;
}

static int find_client_by_name(const char *name)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (g_clients[i].fd >= 0 && g_clients[i].joined &&
            strcmp(g_clients[i].username, name) == 0)
            return i;
    return -1;
}

static int add_client(int fd, const char *ip)
{
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].fd < 0) {
            memset(&g_clients[i], 0, sizeof(g_clients[i]));
            g_clients[i].fd = fd;
            strncpy(g_clients[i].ip, ip, sizeof(g_clients[i].ip) - 1);
            return i;
        }
    }
    return -1;
}

/* Close a client, log the disconnect (if it had joined) and free the slot. */
static void remove_client(int ci, const char *reason)
{
    client_t *c = &g_clients[ci];
    if (c->fd >= 0) {
        if (c->joined)
            server_log("CLIENT_DISCONNECTED username=%s reason=%s",
                       c->username, reason);
        close(c->fd);
    }
    memset(c, 0, sizeof(*c));
    c->fd = -1;
}

/* ------------------------------------------------------------------ */
/* I/O helpers                                                         */
/* ------------------------------------------------------------------ */

/* Send the whole buffer, handling partial writes and EINTR. */
static int write_all(int fd, const char *buf, size_t len)
{
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;          /* EPIPE / ECONNRESET / ... */
        }
        sent += (size_t)n;
    }
    return 0;
}

/* Format a one-line response, append '\n' and send it to the client. */
static int send_response(int ci, const char *fmt, ...)
{
    char    buf[RESP_BUF_SIZE];
    va_list ap;

    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof(buf) - 1, fmt, ap);
    va_end(ap);
    if (n < 0)
        return -1;

    size_t len = (size_t)n;
    if (len > sizeof(buf) - 2)
        len = sizeof(buf) - 2;          /* clamp (only huge messages) */
    buf[len++] = '\n';
    return write_all(g_clients[ci].fd, buf, len);
}

/* Build "PRICE_UPDATE SYM:price ..." and broadcast it to all tickers. */
static void broadcast_prices(const char *trigger)
{
    char   buf[RESP_BUF_SIZE];
    size_t off = 0;

    int w = snprintf(buf, sizeof(buf), "PRICE_UPDATE");
    if (w > 0)
        off = (size_t)w;

    for (int i = 0; i < g_num_stocks; i++) {
        if (off + SYMBOL_LEN + 32 >= sizeof(buf))
            break;                      /* safety guard */
        w = snprintf(buf + off, sizeof(buf) - off, " %s:%.2f",
                     g_stocks[i].symbol, g_stocks[i].price);
        if (w < 0)
            break;
        off += (size_t)w;
    }

    sendto(g_udp_fd, buf, off, 0,
           (struct sockaddr *)&g_bcast_addr, sizeof(g_bcast_addr));
    server_log("PRICE_BROADCAST trigger=%s", trigger);
}

/* ------------------------------------------------------------------ */
/* Command handling                                                    */
/* ------------------------------------------------------------------ */

static int is_trader(const client_t *c)  { return strcmp(c->type, "TRADER")  == 0; }
static int is_analyst(const client_t *c) { return strcmp(c->type, "ANALYST") == 0; }

static void cmd_join(int ci, char **save)
{
    client_t *c    = &g_clients[ci];
    char     *type = strtok_r(NULL, " \t", save);
    char     *name = strtok_r(NULL, " \t", save);

    if (!type || !name ||
        (strcmp(type, "TRADER") != 0 && strcmp(type, "ANALYST") != 0)) {
        send_response(ci, "ERR UNKNOWN JOIN");
        return;
    }
    if (c->joined) {                            /* already registered */
        send_response(ci, "ERR JOIN name_taken");
        return;
    }
    if (find_client_by_name(name) >= 0) {       /* name in use (any type) */
        send_response(ci, "ERR JOIN name_taken");
        return;
    }

    strncpy(c->username, name, USERNAME_LEN - 1);
    c->username[USERNAME_LEN - 1] = '\0';
    strncpy(c->type, type, TYPE_LEN - 1);
    c->type[TYPE_LEN - 1] = '\0';
    c->joined = 1;

    send_response(ci, "OK JOIN %s", c->username);
    server_log("JOIN username=%s type=%s fd=%d", c->username, c->type, c->fd);
}

static void cmd_buy(int ci, char **save)
{
    client_t *c = &g_clients[ci];
    if (!is_trader(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char *sym  = strtok_r(NULL, " \t", save);
    char *qstr = strtok_r(NULL, " \t", save);
    if (!sym || !qstr) { send_response(ci, "ERR UNKNOWN BUY"); return; }

    int si = find_stock(sym);
    if (si < 0) { send_response(ci, "ERR UNKNOWN_SYMBOL"); return; }

    char *end;
    long qty = strtol(qstr, &end, 10);
    if (*end != '\0' || qty <= 0) { send_response(ci, "ERR UNKNOWN BUY"); return; }

    double old = g_stocks[si].price;
    g_stocks[si].price = old + (double)qty * 0.01;
    c->holdings[si] += (int)qty;

    send_response(ci, "OK BUY %s %ld %.2f", g_stocks[si].symbol, qty, g_stocks[si].price);
    server_log("BUY trader=%s symbol=%s qty=%ld old_price=%.2f new_price=%.2f",
               c->username, g_stocks[si].symbol, qty, old, g_stocks[si].price);
    broadcast_prices("TRADE");
}

static void cmd_sell(int ci, char **save)
{
    client_t *c = &g_clients[ci];
    if (!is_trader(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char *sym  = strtok_r(NULL, " \t", save);
    char *qstr = strtok_r(NULL, " \t", save);
    if (!sym || !qstr) { send_response(ci, "ERR UNKNOWN SELL"); return; }

    int si = find_stock(sym);
    if (si < 0) { send_response(ci, "ERR UNKNOWN_SYMBOL"); return; }

    char *end;
    long qty = strtol(qstr, &end, 10);
    if (*end != '\0' || qty <= 0) { send_response(ci, "ERR UNKNOWN SELL"); return; }

    if (c->holdings[si] < qty) {                /* not enough shares */
        send_response(ci, "ERR INSUFFICIENT_SHARES");
        return;                                 /* no price change, no broadcast */
    }

    double old = g_stocks[si].price;
    double np  = old - (double)qty * 0.01;
    if (np < 0.01) np = 0.01;                   /* price floor */
    g_stocks[si].price = np;
    c->holdings[si] -= (int)qty;

    send_response(ci, "OK SELL %s %ld %.2f", g_stocks[si].symbol, qty, g_stocks[si].price);
    server_log("SELL trader=%s symbol=%s qty=%ld old_price=%.2f new_price=%.2f",
               c->username, g_stocks[si].symbol, qty, old, g_stocks[si].price);
    broadcast_prices("TRADE");
}

static void cmd_portfolio(int ci)
{
    client_t *c = &g_clients[ci];
    if (!is_trader(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char   body[RESP_BUF_SIZE];
    size_t off = 0;
    int    any = 0;

    for (int i = 0; i < g_num_stocks; i++) {
        if (c->holdings[i] <= 0)
            continue;
        if (off + SYMBOL_LEN + 16 >= sizeof(body))
            break;
        int w = snprintf(body + off, sizeof(body) - off, "%s%s:%d",
                         any ? "," : "", g_stocks[i].symbol, c->holdings[i]);
        if (w < 0)
            break;
        off += (size_t)w;
        any = 1;
    }

    if (!any)
        send_response(ci, "OK PORTFOLIO EMPTY");
    else
        send_response(ci, "OK PORTFOLIO %s", body);
}

static void cmd_price(int ci, char **save)
{
    client_t *c = &g_clients[ci];
    if (!is_analyst(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char *sym = strtok_r(NULL, " \t", save);
    if (!sym) { send_response(ci, "ERR UNKNOWN_SYMBOL"); return; }

    int si = find_stock(sym);
    if (si < 0) { send_response(ci, "ERR UNKNOWN_SYMBOL"); return; }

    send_response(ci, "OK PRICE %s %.2f", g_stocks[si].symbol, g_stocks[si].price);
}

static void cmd_report(int ci)
{
    client_t *c = &g_clients[ci];
    if (!is_analyst(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char   body[RESP_BUF_SIZE];
    size_t off = 0;

    for (int i = 0; i < g_num_stocks; i++) {
        if (off + SYMBOL_LEN + 32 >= sizeof(body))
            break;
        int w = snprintf(body + off, sizeof(body) - off, "%s%s:%.2f",
                         (i == 0) ? "" : ",", g_stocks[i].symbol, g_stocks[i].price);
        if (w < 0)
            break;
        off += (size_t)w;
    }
    send_response(ci, "OK REPORT %s", body);
}

static void cmd_list(int ci)
{
    client_t *c = &g_clients[ci];
    if (!is_analyst(c)) { send_response(ci, "ERR UNAUTHORIZED"); return; }

    char   body[RESP_BUF_SIZE];
    size_t off = 0;
    int    any = 0;

    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].fd < 0 || !g_clients[i].joined)
            continue;
        if (off + USERNAME_LEN + 2 >= sizeof(body))
            break;
        int w = snprintf(body + off, sizeof(body) - off, "%s%s",
                         any ? "," : "", g_clients[i].username);
        if (w < 0)
            break;
        off += (size_t)w;
        any = 1;
    }
    send_response(ci, "OK LIST %s", body);
}

/*
 * Process one complete command line.
 * Returns 0 to keep the client, -1 if the client was disconnected.
 */
static int handle_line(int ci, char *line)
{
    client_t *c = &g_clients[ci];
    char     *save = NULL;
    char     *cmd  = strtok_r(line, " \t", &save);

    if (!cmd)
        return 0;                               /* empty line -> ignore */

    if (strcmp(cmd, "QUIT") == 0) {
        send_response(ci, "OK QUIT");
        remove_client(ci, "QUIT");
        return -1;
    }
    if (strcmp(cmd, "JOIN") == 0) {
        cmd_join(ci, &save);
        return 0;
    }

    /* Every other command requires a prior JOIN. */
    if (!c->joined) {
        send_response(ci, "ERR NOT_JOINED");
        return 0;
    }

    if      (strcmp(cmd, "BUY")       == 0) cmd_buy(ci, &save);
    else if (strcmp(cmd, "SELL")      == 0) cmd_sell(ci, &save);
    else if (strcmp(cmd, "PORTFOLIO") == 0) cmd_portfolio(ci);
    else if (strcmp(cmd, "PRICE")     == 0) cmd_price(ci, &save);
    else if (strcmp(cmd, "REPORT")    == 0) cmd_report(ci);
    else if (strcmp(cmd, "LIST")      == 0) cmd_list(ci);
    else                                    send_response(ci, "ERR UNKNOWN %s", cmd);

    return 0;
}

/*
 * Read available bytes from a client and extract complete lines.
 * Returns 0 to keep the client, -1 if it was disconnected.
 */
static int handle_client_read(int ci)
{
    client_t *c = &g_clients[ci];
    char      tmp[1024];

    ssize_t n = recv(c->fd, tmp, sizeof(tmp), 0);
    if (n == 0) {                               /* orderly hangup / EOF */
        remove_client(ci, "hangup");
        return -1;
    }
    if (n < 0) {
        if (errno == EINTR)
            return 0;
        remove_client(ci, "hangup");            /* ECONNRESET etc. */
        return -1;
    }

    for (ssize_t i = 0; i < n; i++) {
        char ch = tmp[i];

        if (ch == '\n') {
            if (c->discarding) {                /* end of an over-long line */
                c->discarding = 0;
                c->buf_len = 0;
                continue;
            }
            int len = c->buf_len;
            if (len > 0 && c->line_buf[len - 1] == '\r')
                len--;                          /* tolerate CRLF */
            c->line_buf[len] = '\0';
            c->buf_len = 0;
            if (handle_line(ci, c->line_buf) == -1)
                return -1;                      /* client gone */
        } else {
            if (c->discarding)
                continue;
            if (c->buf_len >= LINE_MAX_LEN - 1) {   /* line too long */
                send_response(ci, "ERR TOOLONG");
                c->discarding = 1;
                c->buf_len = 0;
                continue;
            }
            c->line_buf[c->buf_len++] = ch;
        }
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* Shutdown                                                            */
/* ------------------------------------------------------------------ */

static void do_shutdown(int listen_fd)
{
    server_log("SHUTDOWN signal=SIGINT");

    const char *bye = "SERVER SHUTDOWN\n";
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].fd >= 0) {
            write_all(g_clients[i].fd, bye, strlen(bye));
            close(g_clients[i].fd);
            g_clients[i].fd = -1;
        }
    }
    if (listen_fd >= 0)
        close(listen_fd);
    if (g_udp_fd >= 0)
        close(g_udp_fd);

    server_log("CLEANUP_DONE clients=0");
}

/* ------------------------------------------------------------------ */
/* Socket setup                                                        */
/* ------------------------------------------------------------------ */

static int make_tcp_listener(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket(tcp)"); return -1; }

    int yes = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) {
        perror("setsockopt(SO_REUSEADDR)"); close(fd); return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons((uint16_t)port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind(tcp)"); close(fd); return -1;
    }
    if (listen(fd, 16) < 0) {
        perror("listen"); close(fd); return -1;
    }
    return fd;
}

static int make_udp_sender(int port)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) { perror("socket(udp)"); return -1; }

    int yes = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes)) < 0) {
        perror("setsockopt(SO_BROADCAST)"); close(fd); return -1;
    }

    memset(&g_bcast_addr, 0, sizeof(g_bcast_addr));
    g_bcast_addr.sin_family      = AF_INET;
    g_bcast_addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);  /* 255.255.255.255 */
    g_bcast_addr.sin_port        = htons((uint16_t)port);
    return fd;
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

int main(int argc, char **argv)
{
    char *stocks_path = NULL;
    char *log_path    = NULL;
    int   tcp_port    = -1;
    int   udp_port    = -1;
    int   opt;

    while ((opt = getopt(argc, argv, "p:u:s:l:")) != -1) {
        switch (opt) {
            case 'p': tcp_port    = atoi(optarg); break;
            case 'u': udp_port    = atoi(optarg); break;
            case 's': stocks_path = optarg;       break;
            case 'l': log_path    = optarg;       break;
            default:  usage(argv[0]); return 1;
        }
    }

    if (!stocks_path || !log_path ||
        tcp_port < 1024 || tcp_port > 65535 ||
        udp_port < 1024 || udp_port > 65535) {
        usage(argv[0]);
        return 1;
    }

    /* Open the log file before any logging happens. */
    g_logfp = fopen(log_path, "a");
    if (!g_logfp) {
        fprintf(stderr, "Cannot open log file '%s': %s\n",
                log_path, strerror(errno));
        return 1;
    }

    if (load_stocks(stocks_path) < 0) {
        fprintf(stderr, "Cannot read stock file '%s': %s\n",
                stocks_path, strerror(errno));
        fclose(g_logfp);
        return 1;
    }

    clients_init();

    /* Install signal handlers. SIGINT must interrupt select() (no SA_RESTART). */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);

    /* Never die from writing to a client that has gone away. */
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = SIG_IGN;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGPIPE, &sa, NULL);

    int listen_fd = make_tcp_listener(tcp_port);
    if (listen_fd < 0) { fclose(g_logfp); return 1; }

    g_udp_fd = make_udp_sender(udp_port);
    if (g_udp_fd < 0) { close(listen_fd); fclose(g_logfp); return 1; }

    server_log("SERVER_START tcp_port=%d udp_port=%d stocks=%d",
               tcp_port, udp_port, g_num_stocks);

    struct timespec last_bcast;
    clock_gettime(CLOCK_MONOTONIC, &last_bcast);

    /* ----------------------- main select loop ----------------------- */
    while (!g_shutdown) {
        /* Recompute the timeout so the next periodic broadcast fires on time. */
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        double elapsed = (double)(now.tv_sec - last_bcast.tv_sec) +
                         (double)(now.tv_nsec - last_bcast.tv_nsec) / 1e9;
        double remaining = (double)BROADCAST_SEC - elapsed;
        if (remaining < 0.0)
            remaining = 0.0;

        struct timeval tv;
        tv.tv_sec  = (time_t)remaining;
        tv.tv_usec = (suseconds_t)((remaining - (double)tv.tv_sec) * 1e6);

        fd_set rset;
        FD_ZERO(&rset);
        FD_SET(listen_fd, &rset);
        FD_SET(g_udp_fd, &rset);
        int maxfd = (listen_fd > g_udp_fd) ? listen_fd : g_udp_fd;
        for (int i = 0; i < MAX_CLIENTS; i++) {
            if (g_clients[i].fd >= 0) {
                FD_SET(g_clients[i].fd, &rset);
                if (g_clients[i].fd > maxfd)
                    maxfd = g_clients[i].fd;
            }
        }

        int r = select(maxfd + 1, &rset, NULL, NULL, &tv);
        if (g_shutdown)
            break;
        if (r < 0) {
            if (errno == EINTR)
                continue;
            perror("select");
            break;
        }

        /* Periodic broadcast if at least BROADCAST_SEC has elapsed. */
        clock_gettime(CLOCK_MONOTONIC, &now);
        elapsed = (double)(now.tv_sec - last_bcast.tv_sec) +
                  (double)(now.tv_nsec - last_bcast.tv_nsec) / 1e9;
        if (elapsed >= (double)BROADCAST_SEC) {
            broadcast_prices("PERIODIC");
            last_bcast = now;
        }

        if (r == 0)
            continue;                           /* timeout only */

        /* Drain (and ignore) anything that arrives on the UDP socket. */
        if (FD_ISSET(g_udp_fd, &rset)) {
            char drain[1024];
            recvfrom(g_udp_fd, drain, sizeof(drain), 0, NULL, NULL);
        }

        /* Service existing clients before accepting new ones. */
        for (int i = 0; i < MAX_CLIENTS; i++) {
            if (g_clients[i].fd >= 0 && FD_ISSET(g_clients[i].fd, &rset))
                handle_client_read(i);
        }

        /* Accept one new connection (if any). */
        if (FD_ISSET(listen_fd, &rset)) {
            struct sockaddr_in cli;
            socklen_t clen = sizeof(cli);
            int cfd = accept(listen_fd, (struct sockaddr *)&cli, &clen);
            if (cfd >= 0) {
                char ip[INET_ADDRSTRLEN];
                if (!inet_ntop(AF_INET, &cli.sin_addr, ip, sizeof(ip)))
                    strncpy(ip, "?", sizeof(ip));
                if (cfd >= FD_SETSIZE) {        /* outside select's range */
                    close(cfd);
                } else {
                    int ci = add_client(cfd, ip);
                    if (ci < 0) {
                        write_all(cfd, "ERR server full\n", 16);
                        close(cfd);
                    } else {
                        server_log("CLIENT_CONNECTED fd=%d ip=%s", cfd, ip);
                    }
                }
            }
        }
    }

    do_shutdown(listen_fd);
    fclose(g_logfp);
    return 0;
}
