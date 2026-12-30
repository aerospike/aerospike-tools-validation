// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//

#include <stdint.h>


//==========================================================
// Typedefs & constants.
//

// The version 1 header: version, element type, then a little-endian 32-bit
// dimension count.
#define VECTOR_HEADER_SZ 6
#define VECTOR_FORMAT_VERSION 1
// The elements may take at most this many bytes.
#define VECTOR_MAX_ELEMENTS_BYTES (1u << 18)

// Why a value fails server 8.2.1's vector check, in the order the server
// checks. Each rule assumes the ones before it passed, so a value counts under
// the first rule it fails.
typedef enum {
	VECTOR_OK,
	VECTOR_SHORT,
	VECTOR_VERSION,
	VECTOR_ELEMENT_TYPE,
	VECTOR_NO_DIMENSIONS,
	VECTOR_TOO_MANY_DIMENSIONS,
	VECTOR_SIZE,
	VECTOR_NON_FINITE,

	VECTOR_N_RESULTS
} vector_result;

typedef struct vector_stats_s {
	uint64_t bins; // bins of particle type 16
	uint64_t results[VECTOR_N_RESULTS]; // those bins by check result
	uint64_t fixed; // malformed ones rewritten as blobs
	uint64_t fix_failed;
	uint64_t cdt_bins; // list/map bins holding vector bytes
	uint64_t cdt_fixed;
	uint64_t cdt_fix_failed;
} vector_stats;


//==========================================================
// Inlines & macros.
//

static inline uint64_t
vector_stats_malformed(const vector_stats *st)
{
	uint64_t n = 0;

	for (int r = VECTOR_OK + 1; r < VECTOR_N_RESULTS; r++) {
		n += __atomic_load_n(&st->results[r], __ATOMIC_RELAXED);
	}

	return n;
}


//==========================================================
// Public API.
//

// Checks a type-16 value the way server 8.2.1's vector_check_all() does, in
// as/src/base/particle_vector.c. That runs vector_check_structure(), in
// as/include/base/particle_vector.h, then the non-finite element scan.
vector_result vector_check(const uint8_t *buf, uint32_t sz);

// The summary line a result counts under.
const char *vector_result_str(vector_result res);
