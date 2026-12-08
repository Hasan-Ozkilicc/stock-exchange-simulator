/*
 * trader.c -- TCP trader client.
 *
 * Usage: ./trader <server_ip> <tcp_port> <username>
 *
 * Connects to the exchange, auto-joins as a TRADER, then forwards the
 * commands typed on stdin (BUY, SELL, PORTFOLIO, QUIT, ...) and prints
 * every server response. Ctrl+D sends QUIT and exits.
 */

#include "client_common.h"

#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv)
{
    if (argc != 4) {
        fprintf(stderr, "Usage: %s <server_ip> <tcp_port> <username>\n", argv[0]);
        return 1;
    }

    int port = atoi(argv[2]);
    if (port < 1024 || port > 65535) {
        fprintf(stderr, "Invalid TCP port '%s' (must be 1024-65535)\n", argv[2]);
        return 1;
    }

    return run_client("TRADER", argv[1], port, argv[3]);
}
