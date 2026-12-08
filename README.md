# Concurrent Stock Exchange Simulator (C, TCP + UDP)

Term project for CSE 344 System Programming at Gebze Technical University (Spring 2026).

A single-threaded exchange server that serves traders and analysts over TCP and broadcasts live prices over UDP.

## Architecture

- **`ServerTrd`** runs one `select()` loop over the TCP listening socket, every connected TCP client and the UDP socket.
- Every BUY or SELL changes the price. The server then broadcasts the new price table over UDP, and also every 5 seconds.
- The 5-second timer is computed from `clock_gettime()` inside the `select()` timeout. There is no `sleep()` and no threads.
- Partial reads use a per-client line buffer. Partial writes are handled by `write_all()`.
- On SIGINT an async-signal-safe flag is set. The loop then notifies every client, closes all descriptors and exits.

| Program | Transport | Role |
|---|---|---|
| `ServerTrd` | TCP + UDP | Exchange server, order handling, logging, price broadcast |
| `trader` | TCP | Sends `BUY`, `SELL`, `PORTFOLIO`, `QUIT` |
| `analyst` | TCP | Sends `PRICE`, `REPORT`, `LIST`, `QUIT`. Trading commands are rejected with `ERR UNAUTHORIZED` |
| `ticker` | UDP | Prints every `PRICE_UPDATE` broadcast. Several tickers can share a port (`SO_REUSEADDR`) |

## Build and run

```bash
make
./ServerTrd -p 9000 -u 9001 -s stocks.txt -l server.log
./trader 127.0.0.1 9000 alice
./analyst 127.0.0.1 9000 bob
./ticker 9001
```

Requirements: Linux, `gcc`, `make`.
