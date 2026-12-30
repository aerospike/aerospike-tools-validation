// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

// What jansson's configure would find on the systems asvalidation builds on.
// Written by hand, so building it needs no autotools. The public part is
// modules/jansson/android/jansson_config.h, which suits any POSIX system.

#pragma once

#define HAVE_CLOSE 1
#define HAVE_FCNTL_H 1
#define HAVE_GETPID 1
#define HAVE_GETTIMEOFDAY 1
#define HAVE_OPEN 1
#define HAVE_READ 1
#define HAVE_SCHED_H 1
#define HAVE_SCHED_YIELD 1
#define HAVE_STDINT_H 1
#define HAVE_SYS_STAT_H 1
#define HAVE_SYS_TIME_H 1
#define HAVE_SYS_TYPES_H 1
#define HAVE_UNISTD_H 1

// The compiler's __atomic builtins.
#define HAVE_ATOMIC_BUILTINS 1

// Seed the hashes from /dev/urandom.
#define USE_URANDOM 1

#define INITIAL_HASHTABLE_ORDER 3
