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

// Tests of --recheck's reading of report lines: the fields it takes, the lines
// it refuses, and one record per digest.

#include <stdio.h>
#include <string.h>

#include <aerospike/as_key.h>
#include <aerospike/as_vector.h>

#include <recheck.h>

static uint32_t g_checks;
static uint32_t g_failures;

static void
expect(bool ok, const char *what, const char *detail)
{
	g_checks++;

	if (! ok) {
		g_failures++;
		fprintf(stderr, "FAIL %s: %s\n", what, detail);
	}
}

#define D1 "8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81"
#define D2 "3a91c40b77e2d5f0816c2e9a4b03d7e15f6a8c22"

// A report line as asvalidation writes it, with the given set, key and
// digest fields.
static const char *
line_of(char *buf, size_t sz, const char *set, const char *key,
		const char *digest)
{
	snprintf(buf, sz, "{\"version\":1,\"detected_at\":\"2026-12-08T22:12:28Z\","
			"\"namespace\":\"test\"%s,\"partition\":653,\"digest\":\"%s\"%s,"
			"\"generation\":7,\"bins\":[{\"name\":\"tags\",\"type\":\"list\","
			"\"particle_type\":20,\"size\":7,\"findings\":[{\"label\":\"Order\","
			"\"fixable\":true,\"fix\":\"failed\",\"reason\":\"a \\\"b\\\" c\"}]}]}",
			set, digest, key);
	return buf;
}

static void
check_ok(const char *name, const char *line, const char *want_set,
		recheck_key_type want_key)
{
	recheck_rec r;
	char why[RECHECK_WHY_SZ] = "";
	bool ok = recheck_parse_line(line, strlen(line), "test", &r, why,
			sizeof(why));

	expect(ok, name, why);

	if (ok) {
		expect(strcmp(r.set, want_set) == 0, name, "set");
		expect(r.has_gen && r.gen == 7, name, "generation");
		expect(r.key_type == want_key, name, "user key type");
		expect(r.digest[0] == 0x8d && r.digest[19] == 0x81, name, "digest");
		free(r.key_buf);
	}
}

static void
check_bad(const char *name, const char *line, const char *want_why)
{
	recheck_rec r;
	char why[RECHECK_WHY_SZ] = "";
	bool ok = recheck_parse_line(line, strlen(line), "test", &r, why,
			sizeof(why));

	expect(! ok, name, "accepted");
	expect(! ok && strstr(why, want_why) != NULL, name, why);
}

static void
test_lines(void)
{
	char buf[1024];
	char big[4096];

	check_ok("string key", line_of(buf, sizeof(buf), ",\"set\":\"users\"",
			",\"user_key\":{\"type\":\"string\",\"value\":\"user-\\u00e9\\\"42\"}",
			D1), "users", RECHECK_KEY_STRING);
	check_ok("no set, no key", line_of(buf, sizeof(buf), "", "", D1), "",
			RECHECK_KEY_NONE);
	check_ok("integer key", line_of(buf, sizeof(buf), ",\"set\":\"s\"",
			",\"user_key\":{\"type\":\"integer\",\"value\":-9223372036854775808}",
			D1), "s", RECHECK_KEY_INTEGER);
	check_ok("bytes key", line_of(buf, sizeof(buf), ",\"set\":\"s\"",
			",\"user_key\":{\"type\":\"bytes\",\"value\":\"AP8Q\"}", D1), "s",
			RECHECK_KEY_BYTES);
	check_ok("bytes key, then an empty one", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"bytes\",\"value\":\"AP8Q\"},\"user_key\":{}",
			D1), "", RECHECK_KEY_NONE);
	check_ok("float key", line_of(buf, sizeof(buf), ",\"set\":\"s\"",
			",\"user_key\":{\"type\":\"float\",\"value\":null}", D1), "s",
			RECHECK_KEY_FLOAT);
	check_ok("upper-case digest", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"8DF238AFFEC6F8E3A2C22D6C54C91C5BC4F3FF81\","
			"\"generation\":7}", "", RECHECK_KEY_NONE);
	check_ok("spaces", " { \"version\" : 1 , \"namespace\" : \"test\" , "
			"\"digest\" : \"" D1 "\" , \"generation\" : 7 } ", "",
			RECHECK_KEY_NONE);

	// The key's value is the decoded string, escapes and all.
	recheck_rec r;
	char why[RECHECK_WHY_SZ];

	line_of(buf, sizeof(buf), "", ",\"user_key\":{\"type\":\"string\","
			"\"value\":\"a\\u00e9\\\"\\ud83d\\ude00\\ud800\"}", D1);
	expect(recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why)) &&
			r.key_sz == 11 && memcmp(r.key_buf, "a\xc3\xa9\"\xf0\x9f\x98\x80"
			"\xef\xbf\xbd", 11) == 0, "string key escapes", why);
	free(r.key_buf);

	line_of(buf, sizeof(buf), "", ",\"user_key\":{\"type\":\"bytes\","
			"\"value\":\"AP8Q\"}", D1);
	expect(recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why)) &&
			r.key_sz == 3 && memcmp(r.key_buf, "\x00\xff\x10", 3) == 0,
			"bytes key value", why);
	free(r.key_buf);

	check_bad("version 2", "{\"version\":2,\"namespace\":\"test\",\"digest\":\""
			D1 "\"}", "version 2");
	check_bad("no version", "{\"namespace\":\"test\",\"digest\":\"" D1 "\"}",
			"no version");
	check_bad("other namespace", "{\"version\":1,\"namespace\":\"bar\","
			"\"digest\":\"" D1 "\"}", "namespace bar, not test");
	check_bad("no digest", "{\"version\":1,\"namespace\":\"test\"}", "no digest");
	check_bad("short digest", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"8df2\"}", "bad digest");
	check_bad("non-hex digest", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"zzf238affec6f8e3a2c22d6c54c91c5bc4f3ff81\"}",
			"bad digest");
	check_bad("set too long", "{\"version\":1,\"namespace\":\"test\",\"set\":\""
			"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\","
			"\"digest\":\"" D1 "\"}", "bad set");
	check_bad("cut short", "{\"version\":1,\"namespace\":\"test\",\"digest\":\""
			D1, "bad digest");
	check_bad("text after", "{\"version\":1,\"namespace\":\"test\",\"digest\":\""
			D1 "\"} x", "text after");
	check_bad("not an object", "[1,2]", "not a JSON object");
	check_bad("a status line", "{\"version\":1,\"type\":\"status\",\"ts\":\"T\","
			"\"percent_complete\":42}", "no namespace");
	check_bad("bad escape", "{\"version\":1,\"namespace\":\"te\\qst\"}",
			"bad namespace");
	check_bad("bad base64 key", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"bytes\",\"value\":\"!!\"}", D1),
			"bad user_key");

	// Nesting past the limit in a skipped field is refused, not recursed into.
	size_t off = (size_t)snprintf(big, sizeof(big),
			"{\"version\":1,\"namespace\":\"test\",\"digest\":\"" D1 "\",\"x\":");

	for (int i = 0; i < 100; i++) {
		big[off++] = '[';
	}

	for (int i = 0; i < 100; i++) {
		big[off++] = ']';
	}

	snprintf(big + off, sizeof(big) - off, "}");
	check_bad("nested 100 deep", big, "bad x");
}

static void
test_load(void)
{
	char buf[1024];
	char *text = NULL;
	size_t text_sz = 0;
	FILE *mem = open_memstream(&text, &text_sz);

	// D1 twice, the first with generation 7 and set "a", then a blank line,
	// then D2.
	fprintf(mem, "%s\n", line_of(buf, sizeof(buf), ",\"set\":\"a\"", "", D1));
	fprintf(mem, "{\"version\":1,\"namespace\":\"test\",\"set\":\"b\","
			"\"digest\":\"" D1 "\",\"generation\":9}\n");
	fprintf(mem, "\n   \n");
	fprintf(mem, "{\"version\":1,\"namespace\":\"test\",\"digest\":\"" D2 "\"}");
	fclose(mem);

	FILE *in = fmemopen(text, text_sz, "r");
	as_vector recs;

	as_vector_init(&recs, sizeof(recheck_rec), 4);
	expect(recheck_load(in, "mem", "test", &recs), "load", "refused");
	fclose(in);
	expect(recs.size == 2, "load", "two digests");

	if (recs.size == 2) {
		const recheck_rec *a = as_vector_get(&recs, 0);
		const recheck_rec *b = as_vector_get(&recs, 1);

		// Sorted by digest: D2 (3a...) before D1 (8d...).
		expect(a->digest[0] == 0x3a && ! a->has_gen, "load", "D2 first");
		expect(b->digest[0] == 0x8d && b->gen == 7 && strcmp(b->set, "a") == 0,
				"load", "D1 keeps its first line");
	}

	recheck_destroy(&recs);
	free(text);

	// A bad line stops the load.
	text = NULL;
	mem = open_memstream(&text, &text_sz);
	fprintf(mem, "{\"version\":1,\"namespace\":\"test\",\"digest\":\"" D2 "\"}\n");
	fprintf(mem, "not json\n");
	fclose(mem);
	in = fmemopen(text, text_sz, "r");
	as_vector_init(&recs, sizeof(recheck_rec), 4);
	expect(! recheck_load(in, "mem", "test", &recs), "bad line", "accepted");
	fclose(in);
	recheck_destroy(&recs);
	free(text);
}

static void
test_key(void)
{
	char buf[1024];
	recheck_rec r;
	char why[RECHECK_WHY_SZ];
	as_key key;

	line_of(buf, sizeof(buf), ",\"set\":\"users\"",
			",\"user_key\":{\"type\":\"integer\",\"value\":42}", D1);
	recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why));
	recheck_key(&r, "test", &key);
	expect(strcmp(key.ns, "test") == 0 && strcmp(key.set, "users") == 0 &&
			key.digest.init && key.digest.value[0] == 0x8d && key.valuep != NULL &&
			as_integer_get(&key.value.integer) == 42, "key", "integer key");
	as_key_destroy(&key);
	free(r.key_buf);
}

int
main(void)
{
	test_lines();
	test_load();
	test_key();

	printf("test_recheck: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
