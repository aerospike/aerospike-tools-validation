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

// Tests of how record_check() counts a list or map bin, in every check mode.
// Each bin is copied into a heap buffer of exactly its size, as the client
// stores it, so AddressSanitizer stops on any read outside the bin. Nothing is
// fixed, so no server is needed.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_bytes.h>
#include <aerospike/as_record.h>

#include <backup.h>
#include <record_check.h>

//==========================================================
// Typedefs & constants.
//

// The counts one bin should leave.
typedef struct expected_s {
	uint64_t list_count;
	uint64_t map_count;
	uint64_t cannot_fix;
	uint64_t cf_corrupt;
	bool logged;
} expected;

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static void
check(const char *name, as_bytes_type type, const uint8_t *bytes, uint32_t sz,
		expected want)
{
	static const struct {
		const char *name;
		bool depth_only;
		bool vector_only;
	} modes[] = {
		{ "full check", false, false },
		{ "--cdt-check-depth-only", true, false },
		{ "--vector-check-only", false, true }
	};

	for (uint32_t m = 0; m < sizeof(modes) / sizeof(modes[0]); m++) {
		uint8_t *buf = malloc(sz);

		memcpy(buf, bytes, sz);

		as_bytes b;

		as_bytes_init_wrap(&b, buf, sz, false);
		as_bytes_set_type(&b, type);

		as_record rec;

		as_record_inita(&rec, 1);
		as_record_set_bytes(&rec, "b", &b);

		backup_config bc;

		memset(&bc, 0, sizeof(bc));
		bc.cdt_max_depth = 64;
		bc.cdt_depth_only = modes[m].depth_only;
		bc.vector_only = modes[m].vector_only;

		uint32_t deepest = 0;
		bool logged = record_check(NULL, &rec, &bc, &deepest);
		expected got = {
			.list_count = bc.cdt_list.count,
			.map_count = bc.cdt_map.count,
			.cannot_fix = bc.cdt_list.cannot_fix + bc.cdt_map.cannot_fix,
			.cf_corrupt = bc.cdt_list.cf_corrupt + bc.cdt_map.cf_corrupt,
			.logged = logged
		};

		g_checks++;

		if (got.list_count != want.list_count ||
				got.map_count != want.map_count ||
				got.cannot_fix != want.cannot_fix ||
				got.cf_corrupt != want.cf_corrupt || got.logged != want.logged) {
			g_failures++;
			fprintf(stderr, "FAIL %s, %s: lists %lu maps %lu cannot fix %lu "
					"corrupt %lu logged %d, want %lu %lu %lu %lu %d\n", name,
					modes[m].name, (unsigned long)got.list_count,
					(unsigned long)got.map_count, (unsigned long)got.cannot_fix,
					(unsigned long)got.cf_corrupt, got.logged,
					(unsigned long)want.list_count,
					(unsigned long)want.map_count,
					(unsigned long)want.cannot_fix,
					(unsigned long)want.cf_corrupt, want.logged);
		}

		as_record_destroy(&rec);
		free(buf);
	}
}


//==========================================================
// Tests.
//

// A list or map bin that holds neither, or nothing, is corrupt and goes to the
// output file. Its particle type picks the counts. Only the first byte is read.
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
		{ "fixext 1, no type", { 0xd4 }, 1 },
		{ "nil", { 0xc0 }, 1 }
	};

	for (uint32_t i = 0; i < sizeof(bins) / sizeof(bins[0]); i++) {
		char name[64];

		snprintf(name, sizeof(name), "list bin, %s", bins[i].name);
		check(name, AS_BYTES_LIST, bins[i].bytes, bins[i].sz,
				(expected){ .list_count = 1, .cannot_fix = 1, .cf_corrupt = 1,
				.logged = true });

		snprintf(name, sizeof(name), "map bin, %s", bins[i].name);
		check(name, AS_BYTES_MAP, bins[i].bytes, bins[i].sz,
				(expected){ .map_count = 1, .cannot_fix = 1, .cf_corrupt = 1,
				.logged = true });
	}
}

// A list or map header picks the counts, whatever the particle type. Each of
// these is sound, so nothing is counted against it or logged.
static void
test_list_or_map(void)
{
	static const uint8_t list[] = { 0x92, 0x01, 0x02 };
	static const uint8_t list16[] = { 0xdc, 0x00, 0x01, 0x01 };
	static const uint8_t map[] = { 0x81, 0x01, 0x02 };
	static const uint8_t map32[] = { 0xdf, 0x00, 0x00, 0x00, 0x01, 0x01, 0x02 };

	check("list bin [1, 2]", AS_BYTES_LIST, list, sizeof(list),
			(expected){ .list_count = 1 });
	check("list bin [1], 16-bit header", AS_BYTES_LIST, list16, sizeof(list16),
			(expected){ .list_count = 1 });
	check("map bin {1: 2}", AS_BYTES_MAP, map, sizeof(map),
			(expected){ .map_count = 1 });
	check("map bin {1: 2}, 32-bit header", AS_BYTES_MAP, map32, sizeof(map32),
			(expected){ .map_count = 1 });
	check("map bin holding [1, 2]", AS_BYTES_MAP, list, sizeof(list),
			(expected){ .list_count = 1 });
}


//==========================================================
// Main.
//

int
main(void)
{
	test_not_list_or_map();
	test_list_or_map();

	printf("test_record_check: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
