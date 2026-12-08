/*
 * client_common.h -- shared TCP client logic for trader and analyst.
 *
 * trader.c and analyst.c are identical apart from the JOIN type string and
 * the log prefix, so the connect/select/print loop lives here once.
 */

#ifndef CLIENT_COMMON_H
#define CLIENT_COMMON_H

/*
 * Connect to <server_ip>:<port>, send "JOIN <type> <username>", then relay
 * stdin lines to the server and print every server response to stdout.
 *
 *   type     -- "TRADER" or "ANALYST" (used for JOIN and the log prefix)
 * Returns 0 on a clean exit, non-zero on a fatal startup error.
 */
int run_client(const char *type, const char *server_ip, int port,
               const char *username);

#endif /* CLIENT_COMMON_H */
