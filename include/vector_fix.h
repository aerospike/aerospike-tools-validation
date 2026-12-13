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

// Room for the error message of a failed write.
#define VECTOR_FIX_ERROR_SZ 96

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
	// Set by vector_fix_record() when a write carrying the bin failed: the
	// status and message of the last such write.
	as_status status;
	char error[VECTOR_FIX_ERROR_SZ];
} vector_finding;

// What vector_fix_record() leaves.
typedef enum {
	VECTOR_FIX_DONE, // every finding was fixed
	// Findings are left. The record is as it was read, or as the fix just
	// wrote it.
	VECTOR_FIX_LEFT,
	// A write failed for a reason other than the server refusing its values,
	// such as the record changing since it was read, or a timeout. What the
	// record holds isn't known.
	VECTOR_FIX_UNKNOWN
} vector_fix_outcome;


//==========================================================
// Public API.
//

// Rewrites the bins in 'findings' (vector_finding entries) that it can fix:
// a malformed type-16 bin as a blob with the same bytes, and a list/map with
// its vectors' subtype changed from 16 to blob and any bytes after the value
// dropped. A list/map whose vectors are in an ordered list or a map key, or
// whose walk stopped early, isn't changed.
//
// The bins are written in one operation with a generation check, so a record
// updated since it was read is not overwritten, and the record's TTL is kept.
// The check can't tell a record deleted and written again: one deleted
// without a durable delete, expired or truncated starts again at generation
// 1, so if it reaches the generation it was read at before the fix writes, it
// is overwritten.
//
// If the server refuses a list/map, the write is retried without the
// lists/maps that hold other findings, then with only the type-16 bins. Each
// list/map left is then written on its own, since the server may refuse one
// for a reason the check didn't predict. After each write, the record is
// changed to match, including its generation, so a list fix that rewrites
// the whole record afterwards carries the change. Adds to st's fix counters,
// and marks each rewritten finding.
vector_fix_outcome vector_fix_record(aerospike *as, as_record *rec,
		as_vector *findings, uint32_t max_depth, vector_stats *st);
