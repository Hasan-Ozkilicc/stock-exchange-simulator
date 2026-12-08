/*
 * analyst.c -- TCP analyst client.
 *
 * Usage: ./analyst <server_ip> <tcp_port> <username>
 *
 * Connects to the exchange, auto-joins as an ANALYST, then forwards the
 * commands typed on stdin (PRICE, REPORT, LIST, QUIT) and prints every
 * server response. BUY/SELL are rejected by the server with
 * ERR UNAUTHORIZED. Ctrl+D sends QUIT and exits.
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

    return run_client("ANALYST", argv[1], port, argv[3]);
}
