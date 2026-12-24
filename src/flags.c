// Copyright 2015 Aerospike
// SPDX-License-Identifier: Apache-2.0

// Not compiled: the Makefile preprocesses this file, and what's left is the
// compiler's debug flag.
#if __GNUC__ > 4 || (__GNUC__ == 4 && __GNUC_MINOR__ >= 5)
-gdwarf-4
#else
-gdwarf-2
#endif
