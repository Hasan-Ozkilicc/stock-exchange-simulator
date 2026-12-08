# CSE 344 Term Project -- Concurrent Stock Exchange Simulator
# Builds all four programs with the required flags.

CC      = gcc
CFLAGS  = -Wall -Wextra -std=c11
TARGETS = ServerTrd trader analyst ticker

all: $(TARGETS)

ServerTrd: ServerTrd.c
	$(CC) $(CFLAGS) -o $@ ServerTrd.c

trader: trader.c client_common.c client_common.h
	$(CC) $(CFLAGS) -o $@ trader.c client_common.c

analyst: analyst.c client_common.c client_common.h
	$(CC) $(CFLAGS) -o $@ analyst.c client_common.c

ticker: ticker.c
	$(CC) $(CFLAGS) -o $@ ticker.c

clean:
	rm -f $(TARGETS) *.o

.PHONY: all clean
