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

// Tests of record_check(): how it counts each list, map and vector bin, and
// the findings it reports for it, in every check mode, and the results of the
// fixes it skips. Each bin is copied into a heap buffer of exactly its size,
// as the client stores it, so AddressSanitizer stops on any read outside the
// bin. Nothing is written, so no server is needed.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_bytes.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_record.h>

#include <backup.h>
#include <record_check.h>
#include <report.h>

//==========================================================
// Typedefs & constants.
//

#define MAX_BINS 4

// A bin of a test record: raw bytes and their particle type.
typedef struct tbin_s {
	const char *name;
	as_bytes_type type;
	const uint8_t *bytes;
	uint32_t sz;
} tbin;

// The counts one bin should leave.
typedef struct expected_s {
	uint64_t list_count;
	uint64_t map_count;
	uint64_t cannot_fix;
	uint64_t cf_corrupt;
	bool logged;
} expected;

typedef enum {
	MODE_FULL,
	MODE_DEPTH_ONLY,
	MODE_VECTOR_ONLY,
	N_MODES
} check_mode;

static const char *const MODE_NAMES[N_MODES] = {
	"full check", "--cdt-check-depth-only", "--vector-check-only"
};

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Test data.
//

// The specification's examples: an ordered list holding 3, 1, 2, and a float
// vector whose header says 3 dimensions but holds 2.
static const uint8_t ORDERED_312[] = { 0x94, 0xc7, 0x00, 0x01, 0x03, 0x01, 0x02 };
static const uint8_t VECTOR_WRONG_SIZE[] = {
	0x01, 0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x3f, 0x00, 0x00, 0x00,
	0x40
};

static const uint8_t LIST_12[] = { 0x92, 0x01, 0x02 };
static const uint8_t LIST_PADDED[] = { 0x92, 0x01, 0x02, 0x00 };
static const uint8_t MAP_DUP[] = { 0x82, 0x01, 0x01, 0x01, 0x02 };
// Key-ordered, keys 2 then 1.
static const uint8_t MAP_KEY_ORDER[] = {
	0x83, 0xc7, 0x00, 0x01, 0xc0, 0x02, 0x00, 0x01, 0x00
};
// {1.5: 1}
static const uint8_t MAP_DOUBLE_KEY[] = {
	0x81, 0xcb, 0x3f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01
};
// [1, wildcard]. A first element that is an extension would be the flags.
static const uint8_t LIST_NONSTORAGE[] = { 0x92, 0x01, 0xd4, 0xff, 0x00 };
// [bytes with subtype 16]
static const uint8_t LIST_VECTOR[] = { 0x91, 0xc4, 0x03, 0x10, 0xaa, 0xbb };
// {bytes with subtype 16: 1}
static const uint8_t MAP_VECTOR_KEY[] = {
	0x81, 0xc4, 0x03, 0x10, 0xaa, 0xbb, 0x01
};
// Ordered [{1.5: 1}, 1], out of order, with an invalid key.
static const uint8_t ORDERED_BAD_KEY[] = {
	0x93, 0xc7, 0x00, 0x01, 0x81, 0xcb, 0x3f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00,
	0x00, 0x01, 0x01
};
// Ordered [bytes with subtype 16, 1], out of order.
static const uint8_t ORDERED_VECTOR[] = {
	0x93, 0xc7, 0x00, 0x01, 0xc4, 0x03, 0x10, 0xaa, 0xbb, 0x01
};

// 65 nested lists, the innermost holding 1, and the same with the innermost
// empty.
// Language blobs in lists and maps, and the start of a Java serialization
// stream.
static const uint8_t LIST_PYTHON[] = { 0x92, 0x01, 0xa3, 0x09, 'p', 'y' };
static const uint8_t MAP_JAVA_KEY[] = { 0x81, 0xa2, 0x07, 0x01, 0x01 };
// An ordered list out of order, [3, 1, ruby].
static const uint8_t ORDERED_RUBY[] = {
	0x94, 0xc7, 0x00, 0x01, 0x03, 0x01, 0xa2, 0x0a, 0x01
};
// [vector, erlang]
static const uint8_t LIST_VECTOR_ERLANG[] = {
	0x92, 0xc4, 0x02, 0x10, 0xaa, 0xa2, 0x0c, 0x01
};
static const uint8_t JAVA_STREAM[] = { 0xac, 0xed, 0x00, 0x05 };
// {"a": {meta: [1]}, "b": wildcard}: the walk finds the nested map corrupt,
// and the check finds the wildcard non-storage. A bin has one unfixable
// reason, the check's.
static const uint8_t MAP_NONSTORAGE_WALK_CORRUPT[] = {
	0x82, 0xa2, 0x03, 'a', 0x81, 0xc7, 0x00, 0x01, 0x91, 0x01,
	0xa2, 0x03, 'b', 0xd4, 0xff, 0x00
};

static uint8_t g_deep[66];
static uint8_t g_deep_padded[67]; // g_deep and a byte of padding
static uint8_t g_deep_empty[65];


//==========================================================
// Helpers.
//

// Runs record_check() on a record of the given bins. Fills rr, and returns
// what record_check() returns. With 'line', also formats the report line while
// the record's bins exist.
static bool
run(const tbin *bins, uint32_t n_bins, check_mode mode, bool cdt_fix,
		bool include_data, backup_config *bc, record_report *rr,
		report_line *line)
{
	uint8_t *bufs[MAX_BINS];
	as_bytes bytes[MAX_BINS];
	as_record rec;

	as_record_inita(&rec, (uint16_t)(n_bins + 1));

	for (uint32_t i = 0; i < n_bins; i++) {
		bufs[i] = malloc(bins[i].sz);
		memcpy(bufs[i], bins[i].bytes, bins[i].sz);
		as_bytes_init_wrap(&bytes[i], bufs[i], bins[i].sz, false);
		as_bytes_set_type(&bytes[i], bins[i].type);
		as_record_set_bytes(&rec, bins[i].name, &bytes[i]);
	}

	// A bin of another type, which no check reads.
	as_record_set_int64(&rec, "i", 7);

	memset(bc, 0, sizeof(*bc));
	bc->cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;
	bc->check_map_keys = mode != MODE_VECTOR_ONLY;
	bc->cdt_depth_only = mode == MODE_DEPTH_ONLY;
	bc->vector_only = mode == MODE_VECTOR_ONLY;
	bc->cdt_fix = cdt_fix;
	bc->include_bin_data = include_data;

	uint32_t deepest = 0;
	bool logged = record_check(NULL, &rec, bc, &deepest, rr);

	if (line != NULL) {
		strcpy(rec.key.ns, "test");
		report_format(line, &rec, rr, "2026-12-08T22:12:28Z", include_data);
	}

	as_record_destroy(&rec);

	for (uint32_t i = 0; i < n_bins; i++) {
		free(bufs[i]);
	}

	return logged;
}

// The report as "bin label fixable[ fix: reason]" entries, joined with "; ".
static void
describe(const record_report *rr, char *out, size_t out_sz)
{
	size_t off = 0;

	out[0] = 0;

	for (uint32_t i = 0; i < rr->n_bins; i++) {
		const bin_report *br = &rr->bins[i];

		for (uint32_t j = 0; j < br->n_findings; j++) {
			const finding *f = &br->findings[j];
			static const char *const fixes[] = { "", " fixed", " failed",
					" skipped" };
			char label[64];

			off += (size_t)snprintf(out + off, out_sz - off, "%s%s %s %s%s%s%s",
					off == 0 ? "" : "; ", br->bin->name,
					report_label(f, label, sizeof(label)),
					f->fixable ? "fixable" : "unfixable", fixes[f->fix],
					f->reason[0] != 0 ? ": " : "", f->reason);
		}
	}
}

static void
fail(const char *name, const char *mode, const char *what, const char *got,
		const char *want)
{
	g_failures++;
	fprintf(stderr, "FAIL %s, %s: %s\n  got  \"%s\"\n  want \"%s\"\n", name,
			mode, what, got, want);
}

// Checks the report of one record in one mode.
static void
check_report(const char *name, const tbin *bins, uint32_t n_bins,
		check_mode mode, bool cdt_fix, const char *want)
{
	backup_config bc;
	record_report rr = { 0 };
	char got[1024];
	bool logged = run(bins, n_bins, mode, cdt_fix, false, &bc, &rr, NULL);

	describe(&rr, got, sizeof(got));
	g_checks++;

	if (strcmp(got, want) != 0) {
		fail(name, MODE_NAMES[mode], "findings", got, want);
	}
	else if (logged != (want[0] != 0)) {
		fail(name, MODE_NAMES[mode], "record_check() result",
				logged ? "true" : "false", want[0] != 0 ? "true" : "false");
	}

	report_destroy(&rr);
}

// Checks how one bin is counted, in every mode.
static void
check_counts(const char *name, as_bytes_type type, const uint8_t *bytes,
		uint32_t sz, expected want)
{
	tbin bin = { "b", type, bytes, sz };

	for (int m = 0; m < N_MODES; m++) {
		backup_config bc;
		record_report rr = { 0 };
		bool logged = run(&bin, 1, (check_mode)m, false, false, &bc, &rr,
				NULL);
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
					MODE_NAMES[m], (unsigned long)got.list_count,
					(unsigned long)got.map_count, (unsigned long)got.cannot_fix,
					(unsigned long)got.cf_corrupt, got.logged,
					(unsigned long)want.list_count,
					(unsigned long)want.map_count,
					(unsigned long)want.cannot_fix,
					(unsigned long)want.cf_corrupt, want.logged);
		}

		report_destroy(&rr);
	}
}


//==========================================================
// Tests.
//

// A list or map bin that holds neither, or nothing, is corrupt and goes in the
// report. Its particle type picks the counts. Only the first byte is read.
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
		check_counts(name, AS_BYTES_LIST, bins[i].bytes, bins[i].sz,
				(expected){ .list_count = 1, .cannot_fix = 1, .cf_corrupt = 1,
				.logged = true });

		snprintf(name, sizeof(name), "map bin, %s", bins[i].name);
		check_counts(name, AS_BYTES_MAP, bins[i].bytes, bins[i].sz,
				(expected){ .map_count = 1, .cannot_fix = 1, .cf_corrupt = 1,
				.logged = true });

		tbin bin = { "b", AS_BYTES_LIST, bins[i].bytes, bins[i].sz };

		for (int m = 0; m < N_MODES; m++) {
			check_report(name, &bin, 1, (check_mode)m, false,
					"b Corrupted unfixable");
		}
	}
}

// A list or map header picks the counts, whatever the particle type. Each of
// these is sound, so nothing is counted against it or reported.
static void
test_list_or_map(void)
{
	static const uint8_t list16[] = { 0xdc, 0x00, 0x01, 0x01 };
	static const uint8_t map[] = { 0x81, 0x01, 0x02 };
	static const uint8_t map32[] = { 0xdf, 0x00, 0x00, 0x00, 0x01, 0x01, 0x02 };

	check_counts("list bin [1, 2]", AS_BYTES_LIST, LIST_12, sizeof(LIST_12),
			(expected){ .list_count = 1 });
	check_counts("list bin [1], 16-bit header", AS_BYTES_LIST, list16,
			sizeof(list16), (expected){ .list_count = 1 });
	check_counts("map bin {1: 2}", AS_BYTES_MAP, map, sizeof(map),
			(expected){ .map_count = 1 });
	check_counts("map bin {1: 2}, 32-bit header", AS_BYTES_MAP, map32,
			sizeof(map32), (expected){ .map_count = 1 });
	check_counts("map bin holding [1, 2]", AS_BYTES_MAP, LIST_12,
			sizeof(LIST_12), (expected){ .list_count = 1 });
}

// Each finding's label is the summary line it counts under, and fixable says
// whether a fix option covers it in that bin. The depth-only and vector-only
// modes skip the order, padding, duplicate key and non-storage checks, and
// the vector-only mode skips the map key check.
static void
test_labels(void)
{
	static const struct {
		const char *name;
		tbin bin;
		const char *want[N_MODES];
	} cases[] = {
		{ "list out of order", { "l", AS_BYTES_LIST, ORDERED_312,
				sizeof(ORDERED_312) },
				{ "l Order fixable", "", "" } },
		{ "list with padding", { "l", AS_BYTES_LIST, LIST_PADDED,
				sizeof(LIST_PADDED) },
				{ "l Padding fixable", "", "" } },
		{ "map with duplicate keys", { "m", AS_BYTES_MAP, MAP_DUP,
				sizeof(MAP_DUP) },
				{ "m Has duplicate keys unfixable", "", "" } },
		{ "key-ordered map out of order", { "m", AS_BYTES_MAP, MAP_KEY_ORDER,
				sizeof(MAP_KEY_ORDER) },
				{ "m Order unfixable", "", "" } },
		{ "map with a double key", { "m", AS_BYTES_MAP, MAP_DOUBLE_KEY,
				sizeof(MAP_DOUBLE_KEY) },
				{ "m Invalid Keys unfixable", "m Invalid Keys unfixable", "" } },
		{ "list holding a wildcard", { "l", AS_BYTES_LIST, LIST_NONSTORAGE,
				sizeof(LIST_NONSTORAGE) },
				{ "l Has non-storage unfixable", "", "" } },
		{ "map with a wildcard and a corrupt nested map", { "m",
				AS_BYTES_MAP, MAP_NONSTORAGE_WALK_CORRUPT,
				sizeof(MAP_NONSTORAGE_WALK_CORRUPT) },
				{ "m Has non-storage unfixable", "m Corrupted unfixable",
				"m Corrupted unfixable" } },
		{ "list nested 65 levels", { "l", AS_BYTES_LIST, g_deep,
				sizeof(g_deep) },
				{ "l Rejected by server 8.2+ unfixable",
				"l Rejected by server 8.2+ unfixable",
				"l Rejected by server 8.2+ unfixable" } },
		{ "list nested 65 levels via an empty list", { "l", AS_BYTES_LIST,
				g_deep_empty, sizeof(g_deep_empty) },
				{ "l Only via empty lists/maps unfixable",
				"l Only via empty lists/maps unfixable",
				"l Only via empty lists/maps unfixable" } },
		{ "malformed vector", { "v", AS_BYTES_VECTOR, VECTOR_WRONG_SIZE,
				sizeof(VECTOR_WRONG_SIZE) },
				{ "v Malformed vector: Size fixable",
				"v Malformed vector: Size fixable",
				"v Malformed vector: Size fixable" } },
		{ "list holding vector bytes", { "l", AS_BYTES_LIST, LIST_VECTOR,
				sizeof(LIST_VECTOR) },
				{ "l List/Map bins with vector bytes fixable",
				"l List/Map bins with vector bytes fixable",
				"l List/Map bins with vector bytes fixable" } },
		{ "map with a vector key", { "m", AS_BYTES_MAP, MAP_VECTOR_KEY,
				sizeof(MAP_VECTOR_KEY) },
				{ "m Invalid Keys unfixable; m List/Map bins with vector bytes unfixable",
				"m Invalid Keys unfixable; m List/Map bins with vector bytes unfixable",
				"m List/Map bins with vector bytes unfixable" } },
		{ "ordered list holding vector bytes, out of order", { "l",
				AS_BYTES_LIST, ORDERED_VECTOR, sizeof(ORDERED_VECTOR) },
				{ "l List/Map bins with vector bytes unfixable; l Order fixable",
				"l List/Map bins with vector bytes unfixable",
				"l List/Map bins with vector bytes unfixable" } },
		{ "Java blob", { "j", AS_BYTES_JAVA, JAVA_STREAM,
				sizeof(JAVA_STREAM) },
				{ "j Language blob: Java fixable", "", "" } },
		{ "Erlang blob, empty", { "e", AS_BYTES_ERLANG, JAVA_STREAM, 0 },
				{ "e Language blob: Erlang fixable", "", "" } },
		{ "list holding a Python blob", { "l", AS_BYTES_LIST, LIST_PYTHON,
				sizeof(LIST_PYTHON) },
				{ "l List/Map bins with language blobs fixable", "", "" } },
		{ "map with a Java key", { "m", AS_BYTES_MAP, MAP_JAVA_KEY,
				sizeof(MAP_JAVA_KEY) },
				{ "m Invalid Keys unfixable; m List/Map bins with language blobs unfixable",
				"m Invalid Keys unfixable", "" } },
		{ "ordered list holding a Ruby blob, out of order", { "l",
				AS_BYTES_LIST, ORDERED_RUBY, sizeof(ORDERED_RUBY) },
				{ "l List/Map bins with language blobs unfixable; l Order fixable",
				"", "" } },
		{ "list holding vector bytes and an Erlang blob", { "l",
				AS_BYTES_LIST, LIST_VECTOR_ERLANG, sizeof(LIST_VECTOR_ERLANG) },
				{ "l List/Map bins with vector bytes fixable; l List/Map bins with language blobs fixable",
				"l List/Map bins with vector bytes fixable",
				"l List/Map bins with vector bytes fixable" } },
		{ "sound list", { "l", AS_BYTES_LIST, LIST_12, sizeof(LIST_12) },
				{ "", "", "" } }
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		for (int m = 0; m < N_MODES; m++) {
			check_report(cases[i].name, &cases[i].bin, 1, (check_mode)m, false,
					cases[i].want[m]);
		}
	}

	// Only the bins with findings are reported, in the record's order.
	tbin bins[] = {
		{ "a", AS_BYTES_LIST, LIST_12, sizeof(LIST_12) },
		{ "b", AS_BYTES_MAP, MAP_DUP, sizeof(MAP_DUP) },
		{ "c", AS_BYTES_LIST, LIST_12, sizeof(LIST_12) },
		{ "d", AS_BYTES_LIST, LIST_PADDED, sizeof(LIST_PADDED) }
	};

	check_report("four bins, two with findings", bins, 4, MODE_FULL, false,
			"b Has duplicate keys unfixable; d Padding fixable");
}

// The fixes that can be skipped without a write. A validation run has no fix
// results.
static void
test_fix_results(void)
{
	// The fix of a list nested too deep would write it whole. A list beside
	// it is fixed, which needs a client, so isn't tested here.
	tbin deep = { "d", AS_BYTES_LIST, g_deep_padded, sizeof(g_deep_padded) };

	check_report("padded list nested too deep", &deep, 1, MODE_FULL, true,
			"d Rejected by server 8.2+ unfixable; d Padding fixable skipped: "
			"bin is nested too deep");
	check_report("padded list nested too deep", &deep, 1, MODE_FULL, false,
			"d Rejected by server 8.2+ unfixable; d Padding fixable");

	tbin bad_key = { "l", AS_BYTES_LIST, ORDERED_BAD_KEY,
			sizeof(ORDERED_BAD_KEY) };

	check_report("list out of order, with an invalid key", &bad_key, 1,
			MODE_FULL, true, "l Invalid Keys unfixable; l Order fixable "
			"skipped: bin has an invalid map key");

	tbin vec = { "l", AS_BYTES_LIST, ORDERED_VECTOR, sizeof(ORDERED_VECTOR) };

	check_report("list out of order, holding vector bytes", &vec, 1,
			MODE_FULL, true, "l List/Map bins with vector bytes unfixable; "
			"l Order fixable skipped: vector findings left in the record");
}

// Language blobs are counted per language, and as lists/maps holding them, in
// the full check only.
static void
test_lang_counts(void)
{
	for (int t = AS_BYTES_JAVA; t <= AS_BYTES_ERLANG; t++) {
		tbin bins[] = {
			{ "b", (as_bytes_type)t, JAVA_STREAM, sizeof(JAVA_STREAM) },
			{ "l", AS_BYTES_LIST, LIST_PYTHON, sizeof(LIST_PYTHON) },
			{ "m", AS_BYTES_MAP, MAP_JAVA_KEY, sizeof(MAP_JAVA_KEY) }
		};

		for (int m = 0; m < N_MODES; m++) {
			backup_config bc;
			record_report rr = { 0 };

			run(bins, 3, (check_mode)m, false, false, &bc, &rr, NULL);

			uint64_t want = m == MODE_FULL ? 1 : 0;
			bool ok = bc.lang.bins == want && bc.lang.cdt_bins == 2 * want;

			for (int l = 0; l < N_LANGS; l++) {
				ok = ok && bc.lang.results[l] ==
						(l == t - AS_BYTES_JAVA ? want : 0);
			}

			g_checks++;

			if (! ok) {
				g_failures++;
				fprintf(stderr, "FAIL language blob counts, type %d, %s: bins "
						"%lu, lists/maps %lu\n", t, MODE_NAMES[m],
						(unsigned long)bc.lang.bins,
						(unsigned long)bc.lang.cdt_bins);
			}

			report_destroy(&rr);
		}
	}
}

// --include-bin-data writes each reported bin's bytes as read, base64, and
// nothing for the other bins.
static void
test_bin_data(void)
{
	tbin bins[] = {
		{ "tags", AS_BYTES_LIST, ORDERED_312, sizeof(ORDERED_312) },
		{ "emb", AS_BYTES_VECTOR, VECTOR_WRONG_SIZE, sizeof(VECTOR_WRONG_SIZE) },
		{ "ok", AS_BYTES_LIST, LIST_12, sizeof(LIST_12) }
	};
	backup_config bc;
	record_report rr = { 0 };
	report_line line = { 0 };

	run(bins, 3, MODE_FULL, false, true, &bc, &rr, &line);
	g_checks++;

	const char *want_tags = "{\"name\":\"tags\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":7,\"findings\":[{\"label\":\"Order\","
			"\"fixable\":true}],\"data\":\"lMcAAQMBAg==\"}";
	const char *want_emb = "{\"name\":\"emb\",\"type\":\"vector\","
			"\"particle_type\":16,\"size\":14,\"findings\":[{\"label\":"
			"\"Malformed vector: Size\",\"fixable\":true}],\"data\":"
			"\"AQMDAAAAAACAPwAAAEA=\"}";

	if (strstr(line.buf, want_tags) == NULL ||
			strstr(line.buf, want_emb) == NULL ||
			strstr(line.buf, "\"ok\"") != NULL) {
		g_failures++;
		fprintf(stderr, "FAIL bin data: %s", line.buf);
	}

	report_line_free(&line);
	report_destroy(&rr);
}


//==========================================================
// Main.
//

int
main(void)
{
	memset(g_deep, 0x91, 65);
	g_deep[65] = 0x01;
	memcpy(g_deep_padded, g_deep, sizeof(g_deep));
	g_deep_padded[sizeof(g_deep)] = 0x00;
	memset(g_deep_empty, 0x91, 64);
	g_deep_empty[64] = 0x90;

	test_not_list_or_map();
	test_list_or_map();
	test_labels();
	test_fix_results();
	test_lang_counts();
	test_bin_data();

	printf("test_record_check: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
