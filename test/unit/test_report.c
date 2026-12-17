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

// Tests of the report line format against the product specification's
// examples, and of its JSON escaping and user key types.

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_bytes.h>
#include <aerospike/as_key.h>
#include <aerospike/as_record.h>

#include <report.h>

//==========================================================
// Typedefs & constants.
//

#define MAX_BINS 2

// A record to report: its key, and bins of the given sizes.
typedef struct trec_s {
	as_record rec;
	as_bin bins[MAX_BINS];
	as_bytes bytes[MAX_BINS];
	uint8_t *bufs[MAX_BINS];
	record_report rr;
} trec;

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static void
set_digest(as_record *rec, const char *hex)
{
	for (uint32_t i = 0; i < AS_DIGEST_VALUE_SIZE; i++) {
		unsigned v;

		sscanf(hex + 2 * i, "%2x", &v);
		rec->key.digest.value[i] = (uint8_t)v;
	}

	rec->key.digest.init = true;
}

// Adds a bin of 'sz' bytes, all 'fill'.
static as_bin *
add_bin(trec *t, uint32_t i, const char *name, as_bytes_type type, uint32_t sz,
		uint8_t fill)
{
	t->bufs[i] = malloc(sz == 0 ? 1 : sz);
	memset(t->bufs[i], fill, sz);
	as_bytes_init_wrap(&t->bytes[i], t->bufs[i], sz, false);
	as_bytes_set_type(&t->bytes[i], type);
	strcpy(t->bins[i].name, name);
	t->bins[i].valuep = (as_bin_value *)&t->bytes[i];

	return &t->bins[i];
}

static void
destroy(trec *t, uint32_t n_bins)
{
	report_destroy(&t->rr);
	as_key_destroy(&t->rec.key);

	for (uint32_t i = 0; i < n_bins; i++) {
		free(t->bufs[i]);
	}
}

static void
check_line(const char *name, trec *t, const char *detected_at,
		bool include_data, const char *want)
{
	report_line line = { 0 };

	report_format(&line, &t->rec, &t->rr, detected_at, include_data);
	g_checks++;

	if (line.len != strlen(want) || strcmp(line.buf, want) != 0) {
		g_failures++;
		fprintf(stderr, "FAIL %s:\n  got  %s  want %s", name, line.buf, want);
	}

	report_line_free(&line);
}


//==========================================================
// Tests.
//

// The specification's first, third and fourth records, in the validation run
// and the fix run.
static void
test_spec_examples(void)
{
	trec t = { 0 };

	as_key_init_str(&t.rec.key, "test", "users", "user-42");
	set_digest(&t.rec, "8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81");
	t.rr.gen = 7;
	report_add(&t.rr, add_bin(&t, 0, "tags", AS_BYTES_LIST, 7, 0), LABEL_ORDER,
			true);
	check_line("an out-of-order list", &t, "2026-12-08T22:12:28Z", false,
			"{\"version\":1,\"detected_at\":\"2026-12-08T22:12:28Z\","
			"\"namespace\":\"test\",\"set\":\"users\",\"partition\":653,"
			"\"digest\":\"8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81\","
			"\"user_key\":{\"type\":\"string\",\"value\":\"user-42\"},"
			"\"generation\":7,\"bins\":[{\"name\":\"tags\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":7,\"findings\":[{\"label\":\"Order\","
			"\"fixable\":true}]}]}\n");

	report_set_fix(report_find(&t.rr, &t.bins[0], LABEL_ORDER), FIX_FIXED,
			NULL);
	check_line("an out-of-order list, fixed", &t, "2026-12-08T23:02:10Z", false,
			"{\"version\":1,\"detected_at\":\"2026-12-08T23:02:10Z\","
			"\"namespace\":\"test\",\"set\":\"users\",\"partition\":653,"
			"\"digest\":\"8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81\","
			"\"user_key\":{\"type\":\"string\",\"value\":\"user-42\"},"
			"\"generation\":7,\"bins\":[{\"name\":\"tags\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":7,\"findings\":[{\"label\":\"Order\","
			"\"fixable\":true,\"fix\":\"fixed\"}]}]}\n");
	destroy(&t, 1);

	// No set and no stored key.
	t = (trec){ 0 };
	strcpy(t.rec.key.ns, "test");
	set_digest(&t.rec, "c27f0e5d19a3b8466e0f2d71a9c35b84e0d1f6a7");
	t.rr.gen = 12;
	report_add(&t.rr, add_bin(&t, 0, "tree", AS_BYTES_LIST, 1290, 0x91),
			LABEL_DEPTH_OVER, false);

	finding *order = report_add(&t.rr, add_bin(&t, 1, "recent", AS_BYTES_LIST,
			58, 0), LABEL_ORDER, true);

	report_set_fix(order, FIX_SKIPPED, "record has a bin nested too deep");
	check_line("a list nested too deep, beside a skipped list", &t,
			"2026-12-08T23:02:13Z", false,
			"{\"version\":1,\"detected_at\":\"2026-12-08T23:02:13Z\","
			"\"namespace\":\"test\",\"partition\":4034,"
			"\"digest\":\"c27f0e5d19a3b8466e0f2d71a9c35b84e0d1f6a7\","
			"\"generation\":12,\"bins\":[{\"name\":\"tree\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":1290,\"findings\":[{\"label\":"
			"\"Rejected by server 8.2+\",\"fixable\":false}]},{\"name\":"
			"\"recent\",\"type\":\"list\",\"particle_type\":20,\"size\":58,"
			"\"findings\":[{\"label\":\"Order\",\"fixable\":true,\"fix\":"
			"\"skipped\",\"reason\":\"record has a bin nested too deep\"}]}]}\n");
	destroy(&t, 2);

	t = (trec){ 0 };
	as_key_init_int64(&t.rec.key, "test", "embeddings", 1001);
	set_digest(&t.rec, "5e0b9d2c8f41a6e3077b1c9d24f5e8a3b6c0d912");
	t.rr.gen = 2;

	finding *vec = report_add(&t.rr, add_bin(&t, 0, "emb", AS_BYTES_VECTOR, 14,
			0), LABEL_MALFORMED_VECTOR, true);

	vec->rule = VECTOR_SIZE;
	report_set_fix(vec, FIX_FAILED, "record changed since it was read");
	check_line("a malformed vector, its fix failed", &t, "2026-12-08T23:02:15Z",
			false,
			"{\"version\":1,\"detected_at\":\"2026-12-08T23:02:15Z\","
			"\"namespace\":\"test\",\"set\":\"embeddings\",\"partition\":2910,"
			"\"digest\":\"5e0b9d2c8f41a6e3077b1c9d24f5e8a3b6c0d912\","
			"\"user_key\":{\"type\":\"integer\",\"value\":1001},"
			"\"generation\":2,\"bins\":[{\"name\":\"emb\",\"type\":\"vector\","
			"\"particle_type\":16,\"size\":14,\"findings\":[{\"label\":"
			"\"Malformed vector: Size\",\"fixable\":true,\"fix\":\"failed\","
			"\"reason\":\"record changed since it was read\"}]}]}\n");
	destroy(&t, 1);
}

// A bin of particle type 7 to 12 has type language_blob and its language in
// the label, and a list holding one has the list/map label.
static void
test_lang_blobs(void)
{
	trec t = { 0 };

	as_key_init_str(&t.rec.key, "test", "legacy", "u1");
	set_digest(&t.rec, "8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81");
	t.rr.gen = 3;

	finding *cs = report_add(&t.rr, add_bin(&t, 0, "obj", AS_BYTES_CSHARP, 5,
			0), LABEL_LANG_BLOB, true);

	cs->lang = LANG_CSHARP;
	report_set_fix(cs, FIX_FIXED, NULL);

	finding *list = report_add(&t.rr, add_bin(&t, 1, "l", AS_BYTES_LIST, 9, 0),
			LABEL_CDT_LANG, false);

	report_set_fix(list, FIX_FAILED, "the bytes could not be retyped");
	check_line("a C# blob and a list holding a language blob", &t,
			"2026-12-12T10:00:00Z", false,
			"{\"version\":1,\"detected_at\":\"2026-12-12T10:00:00Z\","
			"\"namespace\":\"test\",\"set\":\"legacy\",\"partition\":653,"
			"\"digest\":\"8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81\","
			"\"user_key\":{\"type\":\"string\",\"value\":\"u1\"},"
			"\"generation\":3,\"bins\":[{\"name\":\"obj\","
			"\"type\":\"language_blob\",\"particle_type\":8,\"size\":5,"
			"\"findings\":[{\"label\":\"Language blob: C#\",\"fixable\":true,"
			"\"fix\":\"fixed\"}]},{\"name\":\"l\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":9,\"findings\":[{\"label\":"
			"\"List/Map bins with language blobs\",\"fixable\":false,"
			"\"fix\":\"failed\",\"reason\":\"the bytes could not be "
			"retyped\"}]}]}\n");
	destroy(&t, 2);

	for (int l = 0; l < N_LANGS; l++) {
		static const char *const want[N_LANGS] = {
			"Language blob: Java", "Language blob: C#",
			"Language blob: Python", "Language blob: Ruby",
			"Language blob: PHP", "Language blob: Erlang"
		};
		finding f = { .label = LABEL_LANG_BLOB, .lang = (lang_blob)l };
		char out[64];

		g_checks++;

		if (strcmp(report_label(&f, out, sizeof(out)), want[l]) != 0) {
			g_failures++;
			fprintf(stderr, "FAIL label of language %d: %s\n", l, out);
		}
	}
}

// Strings are escaped per RFC 8259, and bytes that aren't well-formed UTF-8
// become U+FFFD, so every line is valid JSON in UTF-8.
static void
test_escaping(void)
{
	trec t = { 0 };
	// A quote, a backslash, a line feed, a tab, 0x01, "é", a lone continuation
	// byte, an overlong "/", a surrogate, and a sequence cut short.
	static const char key[] = "q\"b\\n\nt\t\x01" "\xc3\xa9" "\x80" "\xc0\xaf"
			"\xed\xa0\x80" "\xe2\x82";

	as_key_init_str(&t.rec.key, "test", "s\"et", key);
	set_digest(&t.rec, "0000000000000000000000000000000000000000");
	report_add(&t.rr, add_bin(&t, 0, "b\\n", AS_BYTES_MAP, 0, 0),
			LABEL_DUP_KEYS, false);
	check_line("escaping", &t, "T", true,
			"{\"version\":1,\"detected_at\":\"T\",\"namespace\":\"test\","
			"\"set\":\"s\\\"et\",\"partition\":0,"
			"\"digest\":\"0000000000000000000000000000000000000000\","
			"\"user_key\":{\"type\":\"string\",\"value\":"
			"\"q\\\"b\\\\n\\nt\\t\\u0001\xc3\xa9\\ufffd\\ufffd\\ufffd\\ufffd"
			"\\ufffd\\ufffd\\ufffd\\ufffd\"},"
			"\"generation\":0,\"bins\":[{\"name\":\"b\\\\n\",\"type\":\"map\","
			"\"particle_type\":19,\"size\":0,\"findings\":[{\"label\":"
			"\"Has duplicate keys\",\"fixable\":false}],\"data\":\"\"}]}\n");
	destroy(&t, 1);
}

// A key stored as bytes is base64, and one stored as a double is a float.
static void
test_key_types(void)
{
	static uint8_t raw[] = { 0x00, 0xff, 0x10 };
	trec t = { 0 };

	as_key_init_raw(&t.rec.key, "test", "", raw, sizeof(raw));
	set_digest(&t.rec, "0100000000000000000000000000000000000000");
	report_add(&t.rr, add_bin(&t, 0, "l", AS_BYTES_LIST, 3, 0), LABEL_PADDING,
			true);
	check_line("bytes key", &t, "T", false,
			"{\"version\":1,\"detected_at\":\"T\",\"namespace\":\"test\","
			"\"partition\":1,"
			"\"digest\":\"0100000000000000000000000000000000000000\","
			"\"user_key\":{\"type\":\"bytes\",\"value\":\"AP8Q\"},"
			"\"generation\":0,\"bins\":[{\"name\":\"l\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":3,\"findings\":[{\"label\":"
			"\"Padding\",\"fixable\":true}]}]}\n");
	destroy(&t, 1);
}


// A key stored as a double is a float, and one JSON can't hold, NaN or an
// infinity, is null.
static void
test_float_keys(void)
{
	static const struct {
		double d;
		const char *json;
	} keys[] = {
		{ 1.5, "1.5" }, { -0.25, "-0.25" }, { NAN, "null" },
		{ INFINITY, "null" }, { -INFINITY, "null" },
		{ 0.1, "0.10000000000000001" }
	};

	for (uint32_t i = 0; i < sizeof(keys) / sizeof(keys[0]); i++) {
		trec t = { 0 };
		as_double d;
		char want[512];

		as_key_init_int64(&t.rec.key, "test", "", 0);
		as_double_init(&d, keys[i].d);
		t.rec.key.valuep = (as_key_value *)&d;
		set_digest(&t.rec, "0100000000000000000000000000000000000000");
		report_add(&t.rr, add_bin(&t, 0, "l", AS_BYTES_LIST, 3, 0),
				LABEL_PADDING, true);
		snprintf(want, sizeof(want), "{\"version\":1,\"detected_at\":\"T\","
				"\"namespace\":\"test\",\"partition\":1,"
				"\"digest\":\"0100000000000000000000000000000000000000\","
				"\"user_key\":{\"type\":\"float\",\"value\":%s},"
				"\"generation\":0,\"bins\":[{\"name\":\"l\",\"type\":\"list\","
				"\"particle_type\":20,\"size\":3,\"findings\":[{\"label\":"
				"\"Padding\",\"fixable\":true}]}]}\n", keys[i].json);
		check_line(keys[i].json, &t, "T", false, want);
		t.rec.key.valuep = &t.rec.key.value;
		destroy(&t, 1);
	}
}

// The edges of the UTF-8 check: a 4-byte character passes, and a 4-byte lead
// past U+10FFFF, a byte that never leads, and 3- and 4-byte overlong forms
// each become U+FFFD for every byte. DEL passes, and backspace, form feed and
// carriage return get their short escapes.
static void
test_escaping_edges(void)
{
	trec t = { 0 };
	static const char key[] = "\xf0\x9f\x98\x80" "\xf4\x90\x80\x80" "\xf5"
			"\xe0\x80\xaf" "\xf0\x80\x80\xaf" "\x7f\b\f\r";

	as_key_init_str(&t.rec.key, "test", "", key);
	set_digest(&t.rec, "0000000000000000000000000000000000000000");
	report_add(&t.rr, add_bin(&t, 0, "l", AS_BYTES_LIST, 3, 0), LABEL_PADDING,
			true);
	check_line("escaping edges", &t, "T", false,
			"{\"version\":1,\"detected_at\":\"T\",\"namespace\":\"test\","
			"\"partition\":0,"
			"\"digest\":\"0000000000000000000000000000000000000000\","
			"\"user_key\":{\"type\":\"string\",\"value\":"
			"\"\xf0\x9f\x98\x80"
			"\\ufffd\\ufffd\\ufffd\\ufffd" "\\ufffd" "\\ufffd\\ufffd\\ufffd" "\\ufffd\\ufffd\\ufffd\\ufffd"
			"\x7f\\b\\f\\r\"},"
			"\"generation\":0,\"bins\":[{\"name\":\"l\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":3,\"findings\":[{\"label\":"
			"\"Padding\",\"fixable\":true}]}]}\n");
	destroy(&t, 1);
}

//==========================================================
// Main.
//

int
main(void)
{
	test_spec_examples();
	test_escaping();
	test_key_types();
	test_float_keys();
	test_escaping_edges();
	test_lang_blobs();

	printf("test_report: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
