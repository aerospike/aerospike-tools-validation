// Copyright 2019 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>

#include <backup.h>


//==========================================================
// Typedefs & constants.
//

// From this many keys up, the duplicate-key check of an unordered map sorts
// the keys rather than comparing every pair.
#define DUP_KEY_SORT_MIN 8

// Lists and maps with a NaN inside can't be sorted. As keys, they are compared
// pair by pair, this many times at most, and over this many bytes of keys at
// most, so one map can't hold up the run: long keys that differ only at the
// end take as long to compare as to read.
#define DUP_KEY_MAX_PAIRS 1000000
#define DUP_KEY_MAX_BYTES (64 * 1024 * 1024)

typedef struct cdt_fix_s {
	const uint8_t *contents;
	uint32_t content_sz;
	uint32_t ele_count;
	uint32_t nf_padding;

	bool nf_list_order;

	bool nf_map_order;
	bool nf_map_dupkey;
	bool dup_unchecked; // the duplicate-key check stopped early

	bool need_log;

	// What this bin counts under. cdt_need_fix() also adds it to the run's
	// list or map counts.
	cdt_stats st;
} cdt_fix;


//==========================================================
// Public API.
//

// Order, duplicate-key, padding and corruption checks of one list/map bin.
// Map keys and depth are checked by cdt_walk(). Counts into cf->st, then adds
// that to bc's list or map counts.
bool cdt_need_fix(const uint8_t *buf, uint32_t sz, cdt_fix *cf,
		backup_config *bc);
