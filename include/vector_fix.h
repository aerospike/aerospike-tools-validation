/*
 * Copyright 2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>

#include <shared.h>
#include <vector_check.h>


//==========================================================
// Typedefs & constants.
//

typedef struct vector_stats_s {
	uint64_t bins; // bins of particle type 16
	uint64_t results[VECTOR_N_RESULTS]; // those bins by check result
	uint64_t fixed; // malformed ones rewritten as blobs
	uint64_t fix_failed;
	uint64_t cdt_bins; // list/map bins holding vector bytes
	uint64_t cdt_fixed;
	uint64_t cdt_fix_failed;
} vector_stats;

// A bin of a record that server 8.2.1 refuses as a vector.
typedef struct vector_finding_s {
	as_bin *bin;
	// For a list/map, the flags of its walk. 0 for a malformed type-16 bin.
	uint32_t walk_flags;
	// The list/map also holds something else a server may refuse to store,
	// such as an invalid map key or elements out of order.
	bool other_finding;
	// Set by vector_fix_record() when it rewrote the bin.
	bool written;
} vector_finding;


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

// Rewrites the bins in 'findings' (vector_finding entries) that it can fix:
// a malformed type-16 bin as a blob with the same bytes, and a list/map with
// its vectors' subtype changed from 16 to blob and any bytes after the value
// dropped. A list/map whose vectors are in an ordered list or a map key, or
// whose walk stopped early, isn't changed. The bins are written in one
// operation with a generation check, so a record updated since it was read is
// not overwritten, and the record's TTL is kept. If the server refuses a
// list/map, the write is retried without the list/maps that hold other
// findings, then with only the type-16 bins. The record is then changed to
// match what was written, including its generation, so a list fix that
// rewrites the whole record afterwards carries the change. Adds to st's fix
// counters, and marks each rewritten finding. Returns true if every finding
// was fixed.
bool vector_fix_record(aerospike *as, as_record *rec, as_vector *findings,
		uint32_t max_depth, vector_stats *st);
