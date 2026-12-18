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

// Tests of the order, duplicate-key, padding and corruption checks in
// cdt_check.c. Each
// sample is copied into a heap buffer of exactly its size, as the client
// stores a bin, so AddressSanitizer stops on any read outside the bin.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <cdt_check.h>

#include "msgpack_in.h"
#include "test_buf.h"

//==========================================================
// Typedefs & constants.
//

typedef struct expected_s {
	bool need_fix;
	uint64_t nf_order;
	uint64_t cf_dupkey;
	uint64_t cf_corrupt;
} expected;

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static void
check(const char *name, const uint8_t *bytes, uint32_t sz, expected want)
{
	uint8_t *buf = malloc(sz);

	memcpy(buf, bytes, sz);

	backup_config bc;
	cdt_fix cf = { NULL };

	memset(&bc, 0, sizeof(bc));

	bool need_fix = cdt_need_fix(buf, sz, &cf, &bc);
	uint64_t nf_order = bc.cdt_list.nf_order + bc.cdt_map.nf_order;
	uint64_t cf_dupkey = bc.cdt_map.cf_dupkey;
	uint64_t cf_corrupt = bc.cdt_list.cf_corrupt + bc.cdt_map.cf_corrupt;

	g_checks++;

	if (need_fix != want.need_fix || nf_order != want.nf_order ||
			cf_dupkey != want.cf_dupkey || cf_corrupt != want.cf_corrupt) {
		g_failures++;
		fprintf(stderr, "FAIL %s: need_fix %d order %lu dupkey %lu corrupt %lu, "
				"want %d %lu %lu %lu\n", name, need_fix, (unsigned long)nf_order,
				(unsigned long)cf_dupkey, (unsigned long)cf_corrupt,
				want.need_fix, (unsigned long)want.nf_order,
				(unsigned long)want.cf_dupkey, (unsigned long)want.cf_corrupt);
	}

	free(buf);
}


//==========================================================
// Tests.
//

// 16- and 32-bit integers right after the header: comparing them must only
// read the integer's own bytes.
static void
test_integers_near_start(void)
{
	static const uint8_t ordered_list[] = {
		0x93, 0xc7, 0x00, 0x01, 0xcd, 0x01, 0x2c, 0xcd, 0x01, 0x2b
	};
	static const uint8_t ordered_list_sorted[] = {
		0x93, 0xc7, 0x00, 0x01, 0xcd, 0x01, 0x2b, 0xcd, 0x01, 0x2c
	};
	static const uint8_t map_dup_u16[] = {
		0x82, 0xcd, 0x01, 0x00, 0x01, 0xcd, 0x01, 0x00, 0x02
	};
	static const uint8_t map_u16[] = {
		0x82, 0xcd, 0x01, 0x00, 0x01, 0xcd, 0x01, 0x01, 0x02
	};
	static const uint8_t map_dup_neg32[] = {
		0x82, 0xd2, 0xff, 0xff, 0xff, 0x00, 0x01, 0xd2, 0xff, 0xff, 0xff, 0x00,
		0x02
	};

	// With 8 or more bytes after the integer, the read loads forward.
	static const uint8_t ordered_list_long[] = {
		0x9d, 0xc7, 0x00, 0x01, 0xce, 0x00, 0x01, 0x00, 0x00, 0xcd, 0x01, 0x2c,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a
	};
	static const uint8_t map_dup_neg32_long[] = {
		0x82, 0xd2, 0xff, 0xff, 0xff, 0x00, 0xa9, 0x03, 'a', 'b', 'c', 'd', 'e',
		'f', 'g', 'h', 0xd2, 0xff, 0xff, 0xff, 0x00, 0x02
	};

	check("ordered list [65536, 300, 1..10]", ordered_list_long,
			sizeof(ordered_list_long),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("map {-256: \"abcdefgh\", -256: 2}", map_dup_neg32_long,
			sizeof(map_dup_neg32_long), (expected){ .cf_dupkey = 1 });
	check("ordered list [300, 299]", ordered_list, sizeof(ordered_list),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("ordered list [299, 300]", ordered_list_sorted,
			sizeof(ordered_list_sorted), (expected){ 0 });
	check("map {256: 1, 256: 2}", map_dup_u16, sizeof(map_dup_u16),
			(expected){ .cf_dupkey = 1 });
	check("map {256: 1, 257: 2}", map_u16, sizeof(map_u16), (expected){ 0 });
	check("map {-256: 1, -256: 2}", map_dup_neg32, sizeof(map_dup_neg32),
			(expected){ .cf_dupkey = 1 });
}


// An ordered list or map whose keys are out of order needs a fix, wherever the
// first out-of-order key is. When it was the last key of a key-ordered map,
// skipping the (zero) remaining pairs looked like a parse failure.
static void
test_order_violation_position(void)
{
	static const uint8_t kmap_last[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0xcd, 0x01, 0x2c, 0x01, 0xcd, 0x01, 0x2b,
		0x02
	};
	static const uint8_t kmap_middle[] = {
		0x84, 0xc7, 0x00, 0x01, 0xc0, 0x03, 0x01, 0x01, 0x02, 0x02, 0x03
	};
	static const uint8_t kmap_last_of_three[] = {
		0x84, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0x03, 0x02, 0x02, 0x03
	};
	static const uint8_t list_last[] = { 0x94, 0xc7, 0x00, 0x01, 0x01, 0x03, 0x02 };
	static const uint8_t list_middle[] = { 0x94, 0xc7, 0x00, 0x01, 0x03, 0x01, 0x02 };

	check("k-ordered map {300: 1, 299: 2}", kmap_last, sizeof(kmap_last),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("k-ordered map {3: 1, 1: 2, 2: 3}", kmap_middle, sizeof(kmap_middle),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("k-ordered map {1: 1, 3: 2, 2: 3}", kmap_last_of_three,
			sizeof(kmap_last_of_three),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("ordered list [1, 3, 2]", list_last, sizeof(list_last),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("ordered list [3, 1, 2]", list_middle, sizeof(list_middle),
			(expected){ .need_fix = true, .nf_order = 1 });
}


// Map headers claiming 2^31 pairs or more, and list headers claiming as many
// elements, over a few real elements. Doubling a map count wrapped, so 2^31
// became 0 and 2^31 + 1 became 2, and adding a list count of 2^32 - 1 wrapped
// the running count. Either way the checks walked the wrong number of
// elements. Each is corrupt: at the top level, nested, and where the ordered
// paths reach it through msgpack_cmp().
static void
test_header_count_wrap(void)
{
	static const uint32_t counts[] = { 0x80000000, 0x80000001, 0xffffffff };

	for (uint32_t i = 0; i < sizeof(counts) / sizeof(counts[0]); i++) {
		uint8_t c0 = (uint8_t)(counts[i] >> 24);
		uint8_t c1 = (uint8_t)(counts[i] >> 16);
		uint8_t c2 = (uint8_t)(counts[i] >> 8);
		uint8_t c3 = (uint8_t)counts[i];
		char name[80];

		const uint8_t map[] = { 0xdf, c0, c1, c2, c3, 0x01, 0x01, 0x02, 0x02 };

		snprintf(name, sizeof(name), "map with %u pairs claimed", counts[i]);
		check(name, map, sizeof(map), (expected){ .cf_corrupt = 1 });

		// The first pair marks the map key-ordered.
		const uint8_t kmap[] = {
			0xdf, c0, c1, c2, c3, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0x02, 0x02
		};

		snprintf(name, sizeof(name), "k-ordered map with %u pairs claimed",
				counts[i]);
		check(name, kmap, sizeof(kmap), (expected){ .cf_corrupt = 1 });

		const uint8_t in_list[] = { 0x92, 0xdf, c0, c1, c2, c3, 0x01, 0x01 };

		snprintf(name, sizeof(name), "list holding a map with %u pairs claimed",
				counts[i]);
		check(name, in_list, sizeof(in_list), (expected){ .cf_corrupt = 1 });

		const uint8_t list_in_list[] = { 0x92, 0xdd, c0, c1, c2, c3, 0x01, 0x01 };

		snprintf(name, sizeof(name), "list holding a list of %u claimed",
				counts[i]);
		check(name, list_in_list, sizeof(list_in_list),
				(expected){ .cf_corrupt = 1 });

		// The caller's count: the first element is a container.
		const uint8_t list[] = { 0xdd, c0, c1, c2, c3, 0x92, 0x01, 0x01 };

		snprintf(name, sizeof(name), "list of %u claimed, holding a list",
				counts[i]);
		check(name, list, sizeof(list), (expected){ .cf_corrupt = 1 });

		// The ordered paths size the elements after the first in msgpack_cmp().
		const uint8_t in_olist[] = {
			0x93, 0xc7, 0x00, 0x01, 0x80, 0xdf, c0, c1, c2, c3, 0x01, 0x01
		};

		snprintf(name, sizeof(name),
				"ordered list holding a map with %u pairs claimed", counts[i]);
		check(name, in_olist, sizeof(in_olist), (expected){ .cf_corrupt = 1 });

		const uint8_t in_list_in_olist[] = {
			0x93, 0xc7, 0x00, 0x01, 0x01, 0x91, 0xdf, c0, c1, c2, c3, 0x01
		};

		snprintf(name, sizeof(name),
				"ordered list holding [map with %u pairs claimed]", counts[i]);
		check(name, in_list_in_olist, sizeof(in_list_in_olist),
				(expected){ .cf_corrupt = 1 });

		const uint8_t key_in_kmap[] = {
			0x83, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0xdf, c0, c1, c2, c3, 0x01
		};

		snprintf(name, sizeof(name),
				"k-ordered map keyed by a map with %u pairs claimed", counts[i]);
		check(name, key_in_kmap, sizeof(key_in_kmap),
				(expected){ .cf_corrupt = 1 });
	}

	// With a duplicate key, the wrapped count ended at once in the duplicate
	// key check instead of running through it: 2^31 + 2 pairs doubled to 4
	// elements, and on the key-ordered path the 2^31 + 1 pairs left after the
	// equal keys at i = 1 doubled to 2.
	static const uint8_t map_dup[] = {
		0xdf, 0x80, 0x00, 0x00, 0x02, 0x01, 0x01, 0x01, 0x02
	};
	static const uint8_t kmap_dup[] = {
		0xdf, 0x80, 0x00, 0x00, 0x04, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0x01,
		0x02, 0x03, 0x03
	};

	check("map with 2^31 + 2 pairs claimed, duplicate key", map_dup,
			sizeof(map_dup), (expected){ .cf_corrupt = 1 });
	check("k-ordered map with 2^31 + 4 pairs claimed, equal keys", kmap_dup,
			sizeof(kmap_dup), (expected){ .cf_corrupt = 1 });

	// msgpack_cmp() adds a list's count to the elements still to come, so
	// with a sibling pending, 2^32 - 1 wrapped the sum to 0 and the rest of
	// the element went unsized: [[5, 1], [<list of 2^32 - 1>, 1]].
	static const uint8_t olist_sibling[] = {
		0x93, 0xc7, 0x00, 0x01, 0x92, 0x05, 0x01, 0x92, 0xdd, 0xff, 0xff, 0xff,
		0xff, 0x01
	};
	static const uint8_t kmap_sibling[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0x92, 0x05, 0x01, 0x01, 0x92, 0xdd, 0xff,
		0xff, 0xff, 0xff, 0x01, 0x01
	};

	check("ordered list, list of 2^32 - 1 claimed beside a sibling",
			olist_sibling, sizeof(olist_sibling), (expected){ .cf_corrupt = 1 });
	check("k-ordered map, list of 2^32 - 1 claimed beside a sibling",
			kmap_sibling, sizeof(kmap_sibling), (expected){ .cf_corrupt = 1 });

	// map16 headers have no check of their own. 32769 nested ones claim
	// 2^32 + 32769 elements in all, which wrapped the running count to 32769,
	// and the list sized clean. Only the running count check sees it.
	uint32_t chain_sz = 1 + 32769 * 3;
	uint8_t *chain = malloc(chain_sz);

	chain[0] = 0x91;

	for (uint32_t i = 0; i < 32768; i++) {
		memcpy(chain + 1 + 3 * i, "\xde\xff\xff", 3);
	}

	memcpy(chain + 1 + 3 * 32768, "\xde\xc0\x00", 3);
	check("list holding 32769 nested map16 headers", chain, chain_sz,
			(expected){ .cf_corrupt = 1 });
	free(chain);
}


// Counts the bytes hold exactly, one byte per element, are valid.
static void
test_count_exact_fit(void)
{
	static const uint8_t list32[] = {
		0x92, 0x01, 0xdd, 0x00, 0x00, 0x00, 0x02, 0x01, 0x02
	};
	static const uint8_t map32[] = {
		0x92, 0x01, 0xdf, 0x00, 0x00, 0x00, 0x01, 0x01, 0x02
	};
	static const uint8_t map[] = { 0x82, 0x01, 0x01, 0x02, 0x02 };

	check("[1, list32 [1, 2]]", list32, sizeof(list32), (expected){ 0 });
	check("[1, map32 {1: 2}]", map32, sizeof(map32), (expected){ 0 });
	check("{1: 1, 2: 2}", map, sizeof(map), (expected){ 0 });
}


// A compare that fails partway through an element: msgpack_cmp() must not go
// on to size the rest from the NULL position the failed parse leaves. The
// first two end in a map claiming 2^31 pairs, inside a later element of an
// ordered list and in a later key of a key-ordered map. The last two, a later
// element or key cut short, crashed asvalidation 2.4.0.
static void
test_failed_compare(void)
{
	static const uint8_t olist[] = {
		0x93, 0xc7, 0x00, 0x01, 0x93, 0x01, 0x80, 0x01, 0x93, 0x01, 0x81, 0xc7,
		0x00, 0x01, 0xdf, 0x80, 0x00, 0x00, 0x00, 0x01
	};
	static const uint8_t kmap[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0x93, 0x01, 0x80, 0x01, 0x01, 0x93, 0x01,
		0x81, 0xc7, 0x00, 0x01, 0xdf, 0x80, 0x00, 0x00, 0x00, 0x01, 0x01
	};

	static const uint8_t olist_short[] = {
		0x93, 0xc7, 0x00, 0x01, 0x93, 0x01, 0x01, 0x01, 0x93, 0x01, 0xd9, 0x05,
		0x61
	};
	static const uint8_t kmap_short[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0x93, 0x01, 0x01, 0x01, 0x01, 0x93, 0x01,
		0xcd, 0x01
	};

	check("ordered list, failed compare", olist, sizeof(olist),
			(expected){ .cf_corrupt = 1 });
	check("k-ordered map, failed compare", kmap, sizeof(kmap),
			(expected){ .cf_corrupt = 1 });
	check("ordered list, element cut short", olist_short, sizeof(olist_short),
			(expected){ .cf_corrupt = 1 });
	check("k-ordered map, key cut short", kmap_short, sizeof(kmap_short),
			(expected){ .cf_corrupt = 1 });

	// An empty key that ends the bin, with no value after it: the compare
	// must not read a type byte past the end.
	static const uint8_t kmap_empty_key[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0xa0
	};
	static const uint8_t kmap_empty_bin8_key[] = {
		0x83, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x01, 0xc4, 0x00
	};

	check("k-ordered map, empty key cut short", kmap_empty_key,
			sizeof(kmap_empty_key), (expected){ .cf_corrupt = 1 });
	check("k-ordered map, empty bin 8 key cut short", kmap_empty_bin8_key,
			sizeof(kmap_empty_bin8_key), (expected){ .cf_corrupt = 1 });
}


// A map of 14 integer keys, 0 to 13, then keys a and b, values 0 to 2: enough
// keys for the duplicate check to sort them.
static void
check_sorted_pair(const char *name, const uint8_t *a, uint32_t a_sz,
		const uint8_t *b, uint32_t b_sz, expected want)
{
	uint8_t map[3 + 14 * 2 + 64];
	uint32_t sz = 0;

	map[sz++] = 0xde;
	map[sz++] = 0x00;
	map[sz++] = 0x10;

	for (uint8_t k = 0; k < 14; k++) {
		map[sz++] = k;
		map[sz++] = 0x00;
	}

	memcpy(map + sz, a, a_sz);
	sz += a_sz;
	map[sz++] = 0x01;
	memcpy(map + sz, b, b_sz);
	sz += b_sz;
	map[sz++] = 0x02;

	check(name, map, sz, want);
}


// The sorted duplicate key check finds equal keys in any encoding, keeps
// different ones apart, and leaves lists with a NaN, which makes their order
// cyclic, to the pairwise check.
static void
test_sorted_dup_keys(void)
{
	static const uint8_t neg1_fix[] = { 0xff };
	static const uint8_t neg1_64[] = {
		0xd3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
	};
	static const uint8_t ab_str[] = { 0xa3, 0x03, 0x61, 0x62 };
	static const uint8_t ab_bin8[] = { 0xc4, 0x03, 0x03, 0x61, 0x62 };
	static const uint8_t big_uint[] = {
		0xcf, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01
	};
	static const uint8_t big_int[] = {
		0xd3, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01
	};
	static const uint8_t empty_str[] = { 0xa0 };
	static const uint8_t empty_bin[] = { 0xc4, 0x00 };

	check_sorted_pair("16 keys, -1 as fixint and int64", neg1_fix,
			sizeof(neg1_fix), neg1_64, sizeof(neg1_64),
			(expected){ .cf_dupkey = 1 });
	check_sorted_pair("16 keys, \"ab\" as fixstr and bin 8", ab_str,
			sizeof(ab_str), ab_bin8, sizeof(ab_bin8),
			(expected){ .cf_dupkey = 1 });
	check_sorted_pair("16 keys, 2^63 + 1 and -2^63 + 1", big_uint,
			sizeof(big_uint), big_int, sizeof(big_int), (expected){ 0 });
	check_sorted_pair("16 keys, empty string and empty blob", empty_str,
			sizeof(empty_str), empty_bin, sizeof(empty_bin),
			(expected){ .cf_dupkey = 1 });

	// Values longer than a byte, holding bytes that read as keys.
	uint8_t ab_values[3 + 16 * 5];
	uint32_t sz = 0;

	ab_values[sz++] = 0xde;
	ab_values[sz++] = 0x00;
	ab_values[sz++] = 0x10;

	for (uint8_t k = 0; k < 16; k++) {
		ab_values[sz++] = k;
		memcpy(ab_values + sz, ab_str, sizeof(ab_str));
		sz += (uint32_t)sizeof(ab_str);
	}

	check("{0: \"ab\", 1: \"ab\", ..., 15: \"ab\"}", ab_values, sz,
			(expected){ 0 });

	// 13 integer keys, then [1.0, "m"], [2.0, "a"], [NaN, "m"]. NaN makes the
	// list order cyclic, so only the pairwise check finds [1.0, "m"] equal
	// to [NaN, "m"].
	static const uint8_t nan_list_keys[] = {
		0xde, 0x00, 0x10,
		0x00, 0x00, 0x01, 0x00, 0x02, 0x00, 0x03, 0x00, 0x04, 0x00, 0x05, 0x00,
		0x06, 0x00, 0x07, 0x00, 0x08, 0x00, 0x09, 0x00, 0x0a, 0x00, 0x0b, 0x00,
		0x0c, 0x00,
		0x92, 0xcb, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0, 0xa2, 0x03, 0x6d, 0x00,
		0x92, 0xcb, 0x40, 0x00, 0, 0, 0, 0, 0, 0, 0xa2, 0x03, 0x61, 0x00,
		0x92, 0xcb, 0x7f, 0xf8, 0, 0, 0, 0, 0, 0, 0xa2, 0x03, 0x6d, 0x00
	};

	check("16 keys, [1.0, \"m\"] equal to [NaN, \"m\"]", nan_list_keys,
			sizeof(nan_list_keys), (expected){ .cf_dupkey = 1 });

	// The sort runs: 20,000 distinct keys take milliseconds sorted, and
	// 2 * 10^8 comparisons, tens of seconds, pair by pair. The results are
	// the same either way, so only the time tells them apart.
	enum { N_KEYS = 20000 };
	uint32_t big_sz = 5 + N_KEYS * 6;
	uint8_t *big = malloc(big_sz);
	uint8_t *p = big;

	*p++ = 0xdf;
	*p++ = 0x00;
	*p++ = 0x00;
	*p++ = (uint8_t)(N_KEYS >> 8);
	*p++ = (uint8_t)N_KEYS;

	for (uint32_t k = 0; k < N_KEYS; k++) {
		*p++ = 0xce;
		*p++ = (uint8_t)(k >> 24);
		*p++ = (uint8_t)(k >> 16);
		*p++ = (uint8_t)(k >> 8);
		*p++ = (uint8_t)k;
		*p++ = 0x00;
	}

	struct timespec t0;
	struct timespec t1;

	clock_gettime(CLOCK_MONOTONIC, &t0);
	check("20000 distinct keys", big, big_sz, (expected){ 0 });
	clock_gettime(CLOCK_MONOTONIC, &t1);
	free(big);

	double secs = (double)(t1.tv_sec - t0.tv_sec) +
			(double)(t1.tv_nsec - t0.tv_nsec) / 1e9;

	g_checks++;

	if (secs > 1.0) {
		g_failures++;
		fprintf(stderr, "FAIL 20000 distinct keys took %.2f s; the sort "
				"didn't run\n", secs);
	}
}


// Extension values compare by their payload. ext16 and ext32 values had no
// payload pointer, so comparing two of them crashed in memcmp(); an ext8,
// ext16 and ext32 value with the same payload compare equal.
static void
test_ext_values(void)
{
	static const uint8_t map_ext16[] = {
		0x83, 0x00, 0x00, 0xc8, 0x00, 0x01, 0x05, 0xaa, 0x01, 0xc8, 0x00, 0x01,
		0x05, 0xbb, 0x02
	};
	static const uint8_t map_ext32[] = {
		0x83, 0x00, 0x00, 0xc9, 0x00, 0x00, 0x00, 0x01, 0x05, 0xaa, 0x01, 0xc9,
		0x00, 0x00, 0x00, 0x01, 0x05, 0xbb, 0x02
	};
	static const uint8_t map_dup_ext16[] = {
		0x83, 0x00, 0x00, 0xc8, 0x00, 0x01, 0x05, 0xaa, 0x01, 0xc8, 0x00, 0x01,
		0x05, 0xaa, 0x02
	};
	static const uint8_t map_dup_ext32[] = {
		0x83, 0x00, 0x00, 0xc9, 0x00, 0x00, 0x00, 0x01, 0x05, 0xaa, 0x01, 0xc9,
		0x00, 0x00, 0x00, 0x01, 0x05, 0xaa, 0x02
	};
	static const uint8_t map_dup_ext8_ext16[] = {
		0x83, 0x00, 0x00, 0xc7, 0x01, 0x05, 0xaa, 0x01, 0xc8, 0x00, 0x01, 0x05,
		0xaa, 0x02
	};
	static const uint8_t map_dup_ext8_ext32[] = {
		0x83, 0x00, 0x00, 0xc7, 0x01, 0x05, 0xaa, 0x01, 0xc9, 0x00, 0x00, 0x00,
		0x01, 0x05, 0xaa, 0x02
	};
	static const uint8_t ordered_ext16[] = {
		0x93, 0xc7, 0x00, 0x01, 0xc8, 0x00, 0x01, 0x05, 0xaa, 0xc8, 0x00, 0x01,
		0x05, 0xbb
	};
	static const uint8_t ordered_ext16_reversed[] = {
		0x93, 0xc7, 0x00, 0x01, 0xc8, 0x00, 0x01, 0x05, 0xbb, 0xc8, 0x00, 0x01,
		0x05, 0xaa
	};
	static const uint8_t ordered_ext32_reversed[] = {
		0x93, 0xc7, 0x00, 0x01, 0xc9, 0x00, 0x00, 0x00, 0x01, 0x05, 0xbb, 0xc9,
		0x00, 0x00, 0x00, 0x01, 0x05, 0xaa
	};

	check("map with ext16 keys aa and bb", map_ext16, sizeof(map_ext16),
			(expected){ 0 });
	check("map with ext32 keys aa and bb", map_ext32, sizeof(map_ext32),
			(expected){ 0 });
	check("map with two ext16 keys aa", map_dup_ext16, sizeof(map_dup_ext16),
			(expected){ .cf_dupkey = 1 });
	check("map with two ext32 keys aa", map_dup_ext32, sizeof(map_dup_ext32),
			(expected){ .cf_dupkey = 1 });
	check("map with ext8 and ext16 keys aa", map_dup_ext8_ext16,
			sizeof(map_dup_ext8_ext16), (expected){ .cf_dupkey = 1 });
	check("map with ext8 and ext32 keys aa", map_dup_ext8_ext32,
			sizeof(map_dup_ext8_ext32), (expected){ .cf_dupkey = 1 });
	check("ordered list of ext16 aa, bb", ordered_ext16, sizeof(ordered_ext16),
			(expected){ 0 });
	check("ordered list of ext16 bb, aa", ordered_ext16_reversed,
			sizeof(ordered_ext16_reversed),
			(expected){ .need_fix = true, .nf_order = 1 });
	check("ordered list of ext32 bb, aa", ordered_ext32_reversed,
			sizeof(ordered_ext32_reversed),
			(expected){ .need_fix = true, .nf_order = 1 });
}

// An extension value cut short at the end of an ordered list or key-ordered
// map: the order check compares it before anything sizes it, so each header
// read must stay in the bin. Each is corrupt.
static void
test_ext_cut_short(void)
{
	static const struct {
		const char *name;
		uint8_t bytes[6];
		uint32_t sz;
	} cuts[] = {
		{ "fixext 1, no type", { 0xd4 }, 1 },
		{ "fixext 1, no data", { 0xd4, 0x05 }, 2 },
		{ "fixext 2, no type", { 0xd5 }, 1 },
		{ "fixext 2, 1 data byte", { 0xd5, 0x05, 0xaa }, 3 },
		{ "fixext 4, 3 data bytes", { 0xd6, 0x05, 0xaa, 0xaa, 0xaa }, 5 },
		{ "fixext 8, no data", { 0xd7, 0x05 }, 2 },
		{ "fixext 16, no data", { 0xd8, 0x05 }, 2 },
		{ "ext 8, no length", { 0xc7 }, 1 },
		{ "ext 8, no type", { 0xc7, 0x01 }, 2 },
		{ "ext 8, no data", { 0xc7, 0x01, 0x05 }, 3 },
		{ "ext 16, no length", { 0xc8 }, 1 },
		{ "ext 16, half a length", { 0xc8, 0x00 }, 2 },
		{ "ext 16, no type", { 0xc8, 0x00, 0x01 }, 3 },
		{ "ext 16, no data", { 0xc8, 0x00, 0x01, 0x05 }, 4 },
		{ "ext 32, no length", { 0xc9 }, 1 },
		{ "ext 32, 3 length bytes", { 0xc9, 0x00, 0x00, 0x00 }, 4 },
		{ "ext 32, no type", { 0xc9, 0x00, 0x00, 0x00, 0x01 }, 5 },
		{ "ext 32, no data", { 0xc9, 0x00, 0x00, 0x00, 0x01, 0x05 }, 6 },
		{ "ext 32, length 2^32 - 1", { 0xc9, 0xff, 0xff, 0xff, 0xff, 0x05 }, 6 }
	};

	for (uint32_t i = 0; i < sizeof(cuts) / sizeof(cuts[0]); i++) {
		// Ordered list [1, cut], and key-ordered map {1: 0, cut: ...}.
		uint8_t list[5 + 6] = { 0x93, 0xc7, 0x00, 0x01, 0x01 };
		uint8_t map[7 + 6] = { 0x83, 0xc7, 0x00, 0x01, 0xc0, 0x01, 0x00 };
		char name[96];

		memcpy(list + 5, cuts[i].bytes, cuts[i].sz);
		memcpy(map + 7, cuts[i].bytes, cuts[i].sz);

		snprintf(name, sizeof(name), "ordered list ending in %s", cuts[i].name);
		check(name, list, 5 + cuts[i].sz, (expected){ .cf_corrupt = 1 });
		snprintf(name, sizeof(name), "key-ordered map ending in %s",
				cuts[i].name);
		check(name, map, 7 + cuts[i].sz, (expected){ .cf_corrupt = 1 });

		// The same cut as the first element of a nested list, and as the first
		// key of a nested map, which the order check compares from the
		// container's first element: [1, [cut]] and [1, {cut: ...}].
		uint8_t nested[6 + 6] = { 0x93, 0xc7, 0x00, 0x01, 0x01, 0x91 };

		memcpy(nested + 6, cuts[i].bytes, cuts[i].sz);
		snprintf(name, sizeof(name), "ordered list ending in [%s]",
				cuts[i].name);
		check(name, nested, 6 + cuts[i].sz, (expected){ .cf_corrupt = 1 });
		nested[5] = 0x81;
		snprintf(name, sizeof(name), "ordered list ending in {%s: ...}",
				cuts[i].name);
		check(name, nested, 6 + cuts[i].sz, (expected){ .cf_corrupt = 1 });
	}
}

// A bin that isn't a list or map, or is cut short in its first value, is
// neither: cdt_need_fix() reads only its first byte, and only if there is one.
static void
test_not_list_or_map(void)
{
	static const struct {
		const char *name;
		uint8_t bytes[5];
		uint32_t sz;
	} bins[] = {
		{ "empty", { 0 }, 0 },
		{ "fixstr of 1, no data", { 0xa1 }, 1 },
		{ "str 8 of 1, no data", { 0xd9, 0x01 }, 2 },
		{ "bin 8 of 1, no data", { 0xc4, 0x01 }, 2 },
		{ "str 16 of 1, no data", { 0xda, 0x00, 0x01 }, 3 },
		{ "bin 32 of 1, no data", { 0xc6, 0x00, 0x00, 0x00, 0x01 }, 5 },
		{ "str 16, half a length", { 0xda, 0x00 }, 2 },
		{ "str 8, no length", { 0xd9 }, 1 },
		{ "int 8, no value", { 0xd0 }, 1 },
		{ "fixext 1, no type", { 0xd4 }, 1 }
	};

	for (uint32_t i = 0; i < sizeof(bins) / sizeof(bins[0]); i++) {
		check(bins[i].name, bins[i].bytes, bins[i].sz, (expected){ 0 });
	}
}


// A str 32 or bin 32 length near 2^32, after a valid first element: the order
// check compares the two before it sizes the second.
static void
test_length_wrap(void)
{
	static const uint8_t heads[] = { 0xc6, 0xdb };

	for (size_t h = 0; h < sizeof(heads); h++) {
		for (uint32_t low = 0xfb; low <= 0xff; low++) {
			const uint8_t list[] = {
				0x93, 0xc7, 0x00, 0x01, 0xa2, 0x03, 'a',
				heads[h], 0xff, 0xff, 0xff, (uint8_t)low
			};
			const uint8_t map[] = {
				0x83, 0xc7, 0x00, 0x01, 0xc0, 0xa2, 0x03, 'a', 0x01,
				heads[h], 0xff, 0xff, 0xff, (uint8_t)low
			};

			check("ordered list, length wrap", list, sizeof(list),
					(expected){ .cf_corrupt = 1 });
			check("key-ordered map, length wrap", map, sizeof(map),
					(expected){ .cf_corrupt = 1 });
		}
	}
}

static double
seconds_since(const struct timespec *t0)
{
	struct timespec t1;

	clock_gettime(CLOCK_MONOTONIC, &t1);

	return (double)(t1.tv_sec - t0->tv_sec) +
			(double)(t1.tv_nsec - t0->tv_nsec) / 1e9;
}

static void
tb_double(tbuf *tb, uint64_t bits)
{
	tb_u8(tb, 0xcb);
	tb_be(tb, bits, 8);
}

#define NAN_BITS 0x7ff8000000000000ULL

// 100000 double keys and 100000 list keys: sorted, they take milliseconds;
// pair by pair, minutes. Lists with a NaN inside can't be sorted, so their
// check stops at its limit and says so. 200 long ones that differ only at the
// end make far fewer pairs than DUP_KEY_MAX_PAIRS but far more bytes than
// DUP_KEY_MAX_BYTES, so only the byte limit can stop them: without it, the
// check would finish and say nothing, however fast the machine.
static void
test_many_keys(void)
{
	static const char *const names[] = {
		"100000 double keys", "100000 list keys", "100000 [NaN, n] keys",
		"200 [NaN, 0 x 7250, n] keys"
	};
	enum { N = 100000, N_LONG = 200, ZEROS = 7250 };

	// Each long key is 3 bytes of header, a 9-byte double, the zeros, a
	// 5-byte n and a 1-byte value.
	_Static_assert((uint64_t)N_LONG * (N_LONG - 1) / 2 < DUP_KEY_MAX_PAIRS,
			"the long keys must stay under the pair limit");
	_Static_assert((uint64_t)N_LONG * (N_LONG - 1) / 2 * 2 * (ZEROS + 17) >
			DUP_KEY_MAX_BYTES, "the long keys must pass the byte limit");

	for (int kind = 0; kind < 4; kind++) {
		tbuf tb = { 0 };
		uint32_t n = kind == 3 ? N_LONG : N;

		tb_u8(&tb, 0xdf);
		tb_be(&tb, n, 4);

		for (uint32_t i = 0; i < n; i++) {
			if (kind == 0) {
				tb_double(&tb, 0x4010000000000000ULL + i);
			}
			else if (kind == 1) {
				tb_u8(&tb, 0x91);
				tb_u8(&tb, 0xce);
				tb_be(&tb, i, 4);
			}
			else if (kind == 2) {
				tb_u8(&tb, 0x92);
				tb_double(&tb, NAN_BITS);
				tb_u8(&tb, 0xce);
				tb_be(&tb, i, 4);
			}
			else {
				tb_u8(&tb, 0xdc);
				tb_be(&tb, ZEROS + 2, 2);
				tb_double(&tb, NAN_BITS);

				for (uint32_t z = 0; z < ZEROS; z++) {
					tb_u8(&tb, 0x00);
				}

				tb_u8(&tb, 0xce);
				tb_be(&tb, i, 4);
			}

			tb_u8(&tb, 0x00);
		}

		backup_config bc;
		cdt_fix cf = { NULL };
		struct timespec t0;

		memset(&bc, 0, sizeof(bc));
		clock_gettime(CLOCK_MONOTONIC, &t0);
		cdt_need_fix(tb.buf, tb.sz, &cf, &bc);

		double secs = seconds_since(&t0);

		g_checks++;

		if (secs > 5.0 || bc.cdt_map.cannot_fix != 0 ||
				bc.cdt_dup_unchecked != (kind >= 2 ? 1 : 0)) {
			g_failures++;
			fprintf(stderr, "FAIL %s: %.2f s, cannot_fix %lu, unchecked %lu\n",
					names[kind], secs, (unsigned long)bc.cdt_map.cannot_fix,
					(unsigned long)bc.cdt_dup_unchecked);
		}

		tb_free(&tb);
	}
}

// The NaN-key byte limit charges what each comparison read. 20 long keys that
// differ only at the end stay under it, so the two equal last ones are found.
// 100 keys [NaN, n, 10 KB blob] differ early, at n, so they cost little: all
// 4950 pairs are compared, and the two equal last ones found, where charging
// whole keys ran out of bytes after about 3350 pairs.
static void
test_nan_key_budget(void)
{
	enum { N_SHORT_RUN = 20, ZEROS = 7250, N_BLOB = 100, BLOB = 10240 };

	_Static_assert((uint64_t)N_SHORT_RUN * (N_SHORT_RUN - 1) / 2 * 2 *
			(ZEROS + 17) < DUP_KEY_MAX_BYTES,
			"the 20 long keys must stay under the byte limit");
	_Static_assert((uint64_t)N_BLOB * (N_BLOB - 1) / 2 * 2 * (BLOB + 18) >
			DUP_KEY_MAX_BYTES, "whole 10 KB keys must pass the byte limit");

	for (int kind = 0; kind < 2; kind++) {
		const char *name = kind == 0 ? "20 [NaN, 0 x 7250, n] keys, two equal" :
				"100 [NaN, n, 10 KB blob] keys, two equal";
		uint32_t n = kind == 0 ? N_SHORT_RUN : N_BLOB;
		tbuf tb = { 0 };

		tb_u8(&tb, 0xdf);
		tb_be(&tb, n, 4);

		for (uint32_t i = 0; i < n; i++) {
			// The last key repeats the one before it.
			uint32_t v = i == n - 1 ? i - 1 : i;

			if (kind == 0) {
				tb_u8(&tb, 0xdc);
				tb_be(&tb, ZEROS + 2, 2);
				tb_double(&tb, NAN_BITS);

				for (uint32_t z = 0; z < ZEROS; z++) {
					tb_u8(&tb, 0x00);
				}

				tb_u8(&tb, 0xce);
				tb_be(&tb, v, 4);
			}
			else {
				tb_u8(&tb, 0x93);
				tb_double(&tb, NAN_BITS);
				tb_u8(&tb, 0xce);
				tb_be(&tb, v, 4);
				tb_u8(&tb, 0xc5);
				tb_be(&tb, BLOB, 2);

				for (uint32_t z = 0; z < BLOB; z++) {
					tb_u8(&tb, 0x00);
				}
			}

			tb_u8(&tb, 0x00);
		}

		backup_config bc;
		cdt_fix cf = { NULL };

		memset(&bc, 0, sizeof(bc));
		cdt_need_fix(tb.buf, tb.sz, &cf, &bc);
		g_checks++;

		if (bc.cdt_dup_unchecked != 0 || bc.cdt_map.cannot_fix != 1) {
			g_failures++;
			fprintf(stderr, "FAIL %s: unchecked %lu, cannot_fix %lu\n", name,
					(unsigned long)bc.cdt_dup_unchecked,
					(unsigned long)bc.cdt_map.cannot_fix);
		}

		tb_free(&tb);
	}
}

static uint32_t g_rand = 1;

static uint32_t
rnd(uint32_t n)
{
	g_rand = g_rand * 1103515245 + 12345;
	return (g_rand >> 16) % n;
}

// A random key from a small pool, so that equal keys are common, in varied
// encodings.
static void
random_key(tbuf *tb, uint32_t depth)
{
	static const uint64_t doubles[] = {
		0, 0x8000000000000000ULL, 0x3ff0000000000000ULL, 0x4000000000000000ULL,
		NAN_BITS, 0xfff8000000000001ULL
	};

	switch (rnd(depth < 2 ? 9 : 6)) {
	case 0:
		tb_u8(tb, (uint8_t)rnd(40));
		break;
	case 1:
		tb_u8(tb, 0xcd);
		tb_be(tb, rnd(40), 2);
		break;
	case 2:
		tb_u8(tb, 0xa3);
		tb_u8(tb, 0x03);
		tb_be(tb, rnd(300), 2);
		break;
	case 3:
		tb_double(tb, doubles[rnd(rnd(4) == 0 ? 6 : 4)]);
		break;
	case 4:
		tb_u8(tb, 0xca);
		tb_be(tb, rnd(2) == 0 ? 0x3f800000 : 0x40000000 + rnd(50), 4);
		break;
	case 5:
		// fixext 1 and ext 8 with the same payload are equal.
		if (rnd(2) == 0) {
			tb_u8(tb, 0xd4);
		}
		else {
			tb_u8(tb, 0xc7);
			tb_u8(tb, 0x01);
		}

		tb_u8(tb, 0x05);
		tb_u8(tb, (uint8_t)rnd(20));
		break;
	case 6:
	case 7: {
		uint32_t n = rnd(4);

		tb_u8(tb, (uint8_t)(0x90 | n));

		for (uint32_t i = 0; i < n; i++) {
			random_key(tb, depth + 1);
		}
		break;
	}
	default: {
		uint32_t n = rnd(3);

		tb_u8(tb, (uint8_t)(0x80 | n));

		for (uint32_t i = 0; i < 2 * n; i++) {
			random_key(tb, depth + 1);
		}
		break;
	}
	}
}

// The duplicate-key check finds a duplicate exactly when comparing every pair
// of keys does.
static void
test_dup_keys_against_pairs(void)
{
	uint32_t n_dup = 0;
	uint32_t n_clean = 0;

	for (uint32_t round = 0; round < 60000; round++) {
		uint32_t n_keys = DUP_KEY_SORT_MIN + rnd(8);
		uint32_t offs[DUP_KEY_SORT_MIN + 8];
		tbuf tb = { 0 };

		tb_u8(&tb, 0xde);
		tb_be(&tb, n_keys, 2);

		for (uint32_t i = 0; i < n_keys; i++) {
			offs[i] = tb.sz;
			random_key(&tb, 0);
			tb_u8(&tb, (uint8_t)rnd(100));
		}

		// A leading ext key is the order flags, not a key.
		if (tb.buf[offs[0]] == 0xd4 || tb.buf[offs[0]] == 0xc7) {
			tb_free(&tb);
			continue;
		}

		bool want = false;

		for (uint32_t i = 0; i < n_keys; i++) {
			for (uint32_t j = i + 1; j < n_keys; j++) {
				msgpack_in a = { .buf = tb.buf, .buf_sz = tb.sz, .offset = offs[i] };
				msgpack_in b = { .buf = tb.buf, .buf_sz = tb.sz, .offset = offs[j] };

				want = want || msgpack_cmp_peek(&a, &b) == MSGPACK_CMP_EQUAL;
			}
		}

		backup_config bc;
		cdt_fix cf = { NULL };

		memset(&bc, 0, sizeof(bc));
		cdt_need_fix(tb.buf, tb.sz, &cf, &bc);
		g_checks++;

		if (bc.cdt_map.cf_dupkey != (want ? 1 : 0) ||
				bc.cdt_map.cf_corrupt != 0 || bc.cdt_dup_unchecked != 0) {
			g_failures++;
			fprintf(stderr, "FAIL random map %u: dupkey %lu, every pair says %d\n",
					round, (unsigned long)bc.cdt_map.cf_dupkey, want);
		}

		n_dup += want ? 1 : 0;
		n_clean += want ? 0 : 1;
		tb_free(&tb);
	}

	g_checks++;

	if (n_dup < 1000 || n_clean < 1000) {
		g_failures++;
		fprintf(stderr, "FAIL random maps: %u with duplicates, %u without\n",
				n_dup, n_clean);
	}
}


//==========================================================
// Main.
//

int
main(void)
{
	test_integers_near_start();
	test_order_violation_position();
	test_header_count_wrap();
	test_count_exact_fit();
	test_failed_compare();
	test_ext_values();
	test_ext_cut_short();
	test_not_list_or_map();
	test_sorted_dup_keys();
	test_length_wrap();
	test_many_keys();
	test_nan_key_budget();
	test_dup_keys_against_pairs();

	printf("test_cdt_check: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
