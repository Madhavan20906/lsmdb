ROOT := ../..
CFLAGS := -O2 -Wall -Wextra -I$(ROOT)/include

example: example.c $(ROOT)/target/release/liblsmdb.a
	$(CC) $(CFLAGS) -o $@ example.c $(ROOT)/target/release/liblsmdb.a -lpthread -ldl -lm

run: example
	rm -rf /tmp/lsmdb-c-example && ./example /tmp/lsmdb-c-example

clean:
	rm -f example
