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

// Tests of the order, duplicate-key and padding checks in cdt_check.c. Each
// sample is copied into a heap buffer of exactly its size, as the client stores
// a bin, so AddressSanitizer stops on any read outside the bin.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <cdt_check.h>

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

const char *__asan_default_options(void);

// Stop on any allocation sized from a corrupt header count, even where the
// system would grant it.
const char *
__asan_default_options(void)
{
	return "max_allocation_size_mb=1024";
}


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


// Map headers claiming 2^31 pairs or more, over a few real elements. Doubling
// the count wrapped: 2^31 became 0 and 2^31 + 1 became 2, so the checks walked
// the wrong number of elements. Each is corrupt, at the top level or nested.
static void
test_header_count_wrap(void)
{
	static const uint32_t counts[] = { 0x80000000, 0x80000001, 0xffffffff };

	for (uint32_t i = 0; i < sizeof(counts) / sizeof(counts[0]); i++) {
		uint8_t c0 = (uint8_t)(counts[i] >> 24);
		uint8_t c1 = (uint8_t)(counts[i] >> 16);
		uint8_t c2 = (uint8_t)(counts[i] >> 8);
		uint8_t c3 = (uint8_t)counts[i];
		char name[64];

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

	printf("test_cdt_check: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
