CC = gcc 
CFILES = toml.c

CFLAGS = -std=c99 -Wall -Wextra 
# Ubuntu's compiler sets _FORTIFY_SOURCE, to 3, at -O2 by itself, and a -D
# would lower it to 2.
FORTIFY := $(if $(findstring _FORTIFY_SOURCE,$(shell $(CC) -O2 -dM -E - \
		</dev/null 2>/dev/null)),,-D_FORTIFY_SOURCE=2)
CFLAGS += -O2 -DNDEBUG -fPIC -fstack-protector-strong $(FORTIFY)
#CFLAGS += -O0 -g

LIB = libtoml.a

all: $(LIB)

libtoml.a: toml.o
	ar -rcs $@ $^

toml.o: toml.h

prefix ?= /usr/local

clean:
	rm -f *.o $(LIB)
