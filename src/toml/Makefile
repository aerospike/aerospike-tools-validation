CC = gcc 
CFILES = toml.c

CFLAGS = -std=c99 -Wall -Wextra 
CFLAGS += -O2 -DNDEBUG -fPIC -fstack-protector-strong -D_FORTIFY_SOURCE=2
#CFLAGS += -O0 -g

LIB = libtoml.a

all: $(LIB)

libtoml.a: toml.o
	ar -rcs $@ $^

prefix ?= /usr/local

clean:
	rm -f *.o $(LIB)
