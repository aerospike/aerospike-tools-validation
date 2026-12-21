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
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <aerospike/as_bytes.h>
#include <aerospike/as_key.h>
#include <aerospike/as_record.h>
#include <aerospike/as_vector.h>
#include <citrusleaf/cf_clock.h>

#include <recheck.h>
#include <report.h>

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
	check_bad("digest of 42 hex digits", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"" D1 "00\"}", "bad digest");
	check_bad("generation -1", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"" D1 "\",\"generation\":-1}", "bad generation");
	check_bad("generation 2^32", "{\"version\":1,\"namespace\":\"test\","
			"\"digest\":\"" D1 "\",\"generation\":4294967296}",
			"bad generation");
	check_bad("version as a string", "{\"version\":\"1\",\"namespace\":"
			"\"test\",\"digest\":\"" D1 "\"}", "bad version");
	check_bad("unknown key type", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"double\",\"value\":1}", D1),
			"bad user_key");
	// An integer key that can't be read, past 64 bits or printed as a double
	// by jq before 1.7, is dropped: the digest picks the record.
	check_ok("integer key past 64 bits", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"integer\","
			"\"value\":9223372036854775808}", D1), "", RECHECK_KEY_NONE);
	check_ok("integer key as a double", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"integer\","
			"\"value\":9.223372036854776e18}", D1), "", RECHECK_KEY_NONE);
	check_ok("negative integer key past 64 bits", line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"integer\","
			"\"value\":-9223372036854775809}", D1), "", RECHECK_KEY_NONE);

	static const char *numbers[] = { "1.5", "-0.5", "1e5", "1E+30", "2.5e-3" };

	for (size_t i = 0; i < sizeof(numbers) / sizeof(numbers[0]); i++) {
		char key[96];
		char name[64];

		snprintf(key, sizeof(key), ",\"user_key\":{\"type\":\"integer\","
				"\"value\":%s}", numbers[i]);
		snprintf(name, sizeof(name), "integer key %s", numbers[i]);
		check_ok(name, line_of(buf, sizeof(buf), "", key, D1), "",
				RECHECK_KEY_NONE);
	}

	// An integer key that isn't one whole number is still a bad line.
	static const char *not_numbers[] = { "\"42\"", "true", "null", "{}", "[]",
			"1.2.3", "-", "1e", "1e+", "1.", "-.5", "01", "42-5", "1e5e5" };

	for (size_t i = 0; i < sizeof(not_numbers) / sizeof(not_numbers[0]); i++) {
		char key[96];
		char name[64];

		snprintf(key, sizeof(key), ",\"user_key\":{\"type\":\"integer\","
				"\"value\":%s}", not_numbers[i]);
		snprintf(name, sizeof(name), "integer key %s", not_numbers[i]);
		check_bad(name, line_of(buf, sizeof(buf), "", key, D1), "bad user_key");
	}

	// A string key too long for the short buffer gets its own.
	char long_key[300 + 1];
	char long_line[1024];

	memset(long_key, 'k', 300);
	long_key[300] = '\0';
	snprintf(big, sizeof(big), ",\"user_key\":{\"type\":\"string\","
			"\"value\":\"%s\"}", long_key);
	line_of(long_line, sizeof(long_line), "", big, D1);

	recheck_rec lr;
	char lwhy[RECHECK_WHY_SZ] = "";

	expect(recheck_parse_line(long_line, strlen(long_line), "test", &lr, lwhy,
			sizeof(lwhy)) && lr.key_type == RECHECK_KEY_STRING &&
			lr.key_sz == 300 && memcmp(lr.key_buf, long_key, 300) == 0,
			"string key of 300 bytes", lwhy);
	free(lr.key_buf);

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

	// Input with no lines, or only blank ones, is no records.
	static const char *const empty[] = { "", "\n  \n\t\n" };

	for (int i = 0; i < 2; i++) {
		FILE *e = tmpfile();

		fputs(empty[i], e);
		rewind(e);
		as_vector_init(&recs, sizeof(recheck_rec), 4);
		expect(recheck_load(e, "mem", "test", &recs) && recs.size == 0,
				i == 0 ? "empty input" : "blank input", "not 0 records");
		fclose(e);
		recheck_destroy(&recs);
	}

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

	// The key the digest was made from is kept. The digest of set "users" and
	// integer key 42 is RIPEMD-160 of "users", type 1 and the key's 8 bytes,
	// big-endian, as openssl dgst -ripemd160 and Python's hashlib give it, so
	// it doesn't come from the client that recheck_key() calls.
	static const char hex[] = "69e283d0a9dac9b4a08c1f3270d7a6ce357a5517";
	uint8_t d[AS_DIGEST_VALUE_SIZE];

	for (int i = 0; i < AS_DIGEST_VALUE_SIZE; i++) {
		unsigned int byte;

		sscanf(hex + 2 * i, "%2x", &byte);
		d[i] = (uint8_t)byte;
	}

	line_of(buf, sizeof(buf), ",\"set\":\"users\"",
			",\"user_key\":{\"type\":\"integer\",\"value\":42}", hex);
	recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why));
	recheck_key(&r, "test", &key);
	expect(strcmp(key.ns, "test") == 0 && strcmp(key.set, "users") == 0 &&
			key.digest.init && memcmp(key.digest.value, d,
			AS_DIGEST_VALUE_SIZE) == 0 && key.valuep != NULL &&
			as_integer_get(&key.value.integer) == 42, "key", "integer key");
	as_key_destroy(&key);
	free(r.key_buf);

	// Another key, as on an edited line, is dropped: a fix's write would send
	// it with send_key, and the report would repeat it. The digest is kept.
	line_of(buf, sizeof(buf), ",\"set\":\"users\"",
			",\"user_key\":{\"type\":\"integer\",\"value\":43}", hex);
	recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why));
	recheck_key(&r, "test", &key);
	expect(key.valuep == NULL && memcmp(key.digest.value, d,
			AS_DIGEST_VALUE_SIZE) == 0, "key", "another integer key kept");
	as_key_destroy(&key);
	free(r.key_buf);

	line_of(buf, sizeof(buf), "",
			",\"user_key\":{\"type\":\"string\",\"value\":\"injected\"}", D1);
	recheck_parse_line(buf, strlen(buf), "test", &r, why, sizeof(why));
	recheck_key(&r, "test", &key);
	expect(key.valuep == NULL, "key", "another string key kept");
	as_key_destroy(&key);
	free(r.key_buf);
}

// recheck_load() of 'text', with standard error kept in 'log'.
static bool
load_logged(const char *text, as_vector *recs, char *log, size_t log_sz)
{
	FILE *in = fmemopen((void *)text, strlen(text), "r");
	FILE *tmp = tmpfile();

	fflush(stderr);

	int saved = dup(STDERR_FILENO);

	dup2(fileno(tmp), STDERR_FILENO);

	bool ok = recheck_load(in, "mem", "test", recs);

	fflush(stderr);
	dup2(saved, STDERR_FILENO);
	close(saved);

	ssize_t n = pread(fileno(tmp), log, log_sz - 1, 0);

	log[n < 0 ? 0 : n] = 0;
	fclose(tmp);
	fclose(in);
	return ok;
}

// This test's build sets RECHECK_MAX_RECS to 3: 3 lines load, the same digest
// thrice making one record, and a 4th line stops the load, naming the limit
// and the line.
static void
test_max_recs(void)
{
	static const char one[] =
			"{\"version\":1,\"namespace\":\"test\",\"digest\":\"" D1 "\"}\n";
	char text[4 * sizeof(one)] = "";
	char log[512];
	as_vector recs;

	for (int i = 0; i < 3; i++) {
		strcat(text, one);
	}

	as_vector_init(&recs, sizeof(recheck_rec), 1);
	expect(load_logged(text, &recs, log, sizeof(log)), "3 lines", log);
	expect(recs.size == 1, "3 lines", "not one record");
	recheck_destroy(&recs);

	strcat(text, one);
	as_vector_init(&recs, sizeof(recheck_rec), 1);
	expect(! load_logged(text, &recs, log, sizeof(log)), "4 lines", "accepted");
	expect(strstr(log, "mem line 4: the report has more than 3 lines") != NULL,
			"4 lines", log);
	recheck_destroy(&recs);

	// The error quotes the line's namespace without its control bytes.
	as_vector_init(&recs, sizeof(recheck_rec), 1);
	expect(! load_logged("{\"version\":1,\"namespace\":\"a\\u001b]0;b\\u0007\","
			"\"digest\":\"" D1 "\"}\n", &recs, log, sizeof(log)), "escape in "
			"the namespace", "accepted");
	expect(strstr(log, "mem line 1: namespace a?]0;b?, not test") != NULL &&
			strchr(log, 0x1b) == NULL && strchr(log, 0x07) == NULL,
			"escape in the namespace", log);
	recheck_destroy(&recs);
}

// Whether two user keys are the same type and value.
static bool
same_key(const as_val *a, const as_val *b)
{
	if (as_val_type(a) != as_val_type(b)) {
		return false;
	}

	switch (as_val_type(a)) {
	case AS_INTEGER:
		return as_integer_get((const as_integer *)a) ==
				as_integer_get((const as_integer *)b);
	case AS_STRING: {
		const as_string *sa = (const as_string *)a;
		const as_string *sb = (const as_string *)b;

		return as_string_len((as_string *)sa) == as_string_len((as_string *)sb) &&
				memcmp(sa->value, sb->value, as_string_len((as_string *)sa)) == 0;
	}
	case AS_BYTES: {
		const as_bytes *ba = (const as_bytes *)a;
		const as_bytes *bb = (const as_bytes *)b;

		return ba->size == bb->size &&
				(ba->size == 0 || memcmp(ba->value, bb->value, ba->size) == 0);
	}
	default:
		return false;
	}
}

// A record of set 'set' with user key 'key', as report_format() writes it,
// with the bin's bytes when 'data' is set.
static void
format_line(report_line *line, const char *set, as_val *key, bool data)
{
	as_record rec;
	record_report rr = { 0 };
	uint8_t buf[3] = { 0 };
	as_bytes b;
	as_bin bin;

	as_record_inita(&rec, 0);
	as_key_init_digest(&rec.key, "test", set, (const uint8_t *)
			"\x8d\xf2\x38\xaf\xfe\xc6\xf8\xe3\xa2\xc2\x2d\x6c\x54\xc9"
			"\x1c\x5b\xc4\xf3\xff\x81");
	rec.key.valuep = (as_key_value *)key;
	rr.gen = 7;
	as_bytes_init_wrap(&b, buf, sizeof(buf), false);
	as_bytes_set_type(&b, AS_BYTES_LIST);
	strcpy(bin.name, "l");
	bin.valuep = (as_bin_value *)&b;
	report_add(&rr, &bin, LABEL_PADDING, true);

	if (data) {
		report_copy_data(&rr);
	}

	report_format(line, &rec, &rr, "T", data);
	report_destroy(&rr);
}

// Report lines that report_format() writes read back as the record's set,
// digest, generation and user key: a set that isn't UTF-8 through set_b64,
// and each type of key, an empty bytes key too, with and without the bin's
// bytes.
static void
test_round_trip(void)
{
	static uint8_t raw[] = { 0x00, 0xff, 'x' };
	as_integer i;
	as_string str;
	as_bytes bytes;
	as_bytes empty;
	static const struct {
		const char *name;
		const char *set;
		bool b64;
	} sets[] = {
		{ "no set", "", false },
		{ "UTF-8 set", "caf\xc3\xa9", false },
		{ "set not UTF-8", "a\xff" "b", true },
		{ "63 bytes not UTF-8", "\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9"
				"\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9"
				"\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9"
				"\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9"
				"\xe9\xe9\xe9\xe9\xe9\xe9\xe9\xe9", true }
	};

	as_integer_init(&i, -42);
	as_string_init(&str, "k\xc3\xa9y", false);
	as_bytes_init_wrap(&bytes, raw, sizeof(raw), false);
	as_bytes_init_wrap(&empty, raw, 0, false);

	as_val *keys[] = { NULL, (as_val *)&i, (as_val *)&str, (as_val *)&bytes,
			(as_val *)&empty };
	recheck_key_type types[] = { RECHECK_KEY_NONE, RECHECK_KEY_INTEGER,
			RECHECK_KEY_STRING, RECHECK_KEY_BYTES, RECHECK_KEY_BYTES };

	for (size_t si = 0; si < sizeof(sets) / sizeof(sets[0]); si++) {
		for (size_t kd = 0; kd < 2 * sizeof(keys) / sizeof(keys[0]); kd++) {
			size_t ki = kd / 2;
			bool data = kd % 2 != 0;
			report_line line = { 0 };
			recheck_rec r;
			char why[RECHECK_WHY_SZ] = "";
			char name[96];

			snprintf(name, sizeof(name), "round trip, %s, key %zu%s",
					sets[si].name, ki, data ? ", with data" : "");
			format_line(&line, sets[si].set, keys[ki], data);
			expect((strstr(line.buf, "\"data\"") != NULL) == data, name,
					line.buf);
			expect((strstr(line.buf, "\"set_b64\"") != NULL) == sets[si].b64,
					name, line.buf);

			if (! recheck_parse_line(line.buf, line.len, "test", &r, why,
					sizeof(why))) {
				expect(false, name, why);
				report_line_free(&line);
				continue;
			}

			expect(strcmp(r.set, sets[si].set) == 0, name, "set");
			expect(r.digest[0] == 0x8d && r.digest[19] == 0x81, name,
					"digest");
			expect(r.has_gen && r.gen == 7, name, "generation");
			expect(r.key_type == types[ki], name, "user key type");

			// The key's own digest, so recheck_key() keeps it. The key
			// copies the value and owns nothing, so it isn't destroyed: that
			// would release the value it shares with keys[].
			if (keys[ki] != NULL) {
				as_key real;

				as_key_init_value(&real, "test", sets[si].set,
						(as_key_value *)keys[ki]);
				memcpy(r.digest, as_key_digest(&real)->value,
						AS_DIGEST_VALUE_SIZE);
			}

			as_key key;

			recheck_key(&r, "test", &key);
			expect(strcmp(key.set, sets[si].set) == 0, name, "key's set");

			if (keys[ki] == NULL) {
				expect(key.valuep == NULL, name, "a user key");
			}
			else {
				expect(key.valuep != NULL &&
						same_key((as_val *)key.valuep, keys[ki]),
						name, "user key value");
			}

			as_key_destroy(&key);
			free(r.key_buf);
			report_line_free(&line);
		}
	}

	// set_b64 must decode to a set name.
	check_bad("set_b64 not base64", "{\"version\":1,\"namespace\":\"test\","
			"\"set_b64\":\"!!!!\",\"digest\":\"" D1 "\"}", "bad set_b64");
	check_bad("set_b64 with a NUL", "{\"version\":1,\"namespace\":\"test\","
			"\"set_b64\":\"YQBi\",\"digest\":\"" D1 "\"}", "bad set_b64");
	check_bad("set_b64 of 64 bytes", "{\"version\":1,\"namespace\":\"test\","
			"\"set_b64\":\"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFh"
			"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYQ==\",\"digest\":\"" D1 "\"}", "bad set_b64");
	check_bad("set of 64 bytes", "{\"version\":1,\"namespace\":\"test\","
			"\"set\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\","
			"\"digest\":\"" D1 "\"}", "bad set");
}

// A batch read that gives each row of the job, in turn, the planned result,
// and returns the planned status. NO_RESPONSE leaves a row as the read found
// it.
typedef struct fake_s {
	const as_status *results;
	uint32_t next;
	as_status status;
	uint32_t checked;
	uint8_t seen[8]; // the first digest byte of each record checked
	uint32_t stop_after; // set stop after this many checks; 0 for never
	volatile bool *stop;
} fake;

static as_status
fake_read(void *udata, as_error *ae, as_batch_records *batch)
{
	fake *f = udata;

	for (uint32_t i = 0; i < batch->list.size; i++) {
		as_batch_read_record *r = as_vector_get(&batch->list, i);
		as_status want = f->results[f->next++];

		if (want != AEROSPIKE_NO_RESPONSE) {
			r->result = want;
		}

		if (want == AEROSPIKE_OK) {
			r->record.gen = 8;
		}
	}

	if (f->status != AEROSPIKE_OK) {
		as_error_update(ae, f->status, "fake");
	}

	return f->status;
}

static bool
fake_check(void *udata, as_record *rec)
{
	fake *f = udata;

	expect(strcmp(rec->key.set, "s") == 0, "job", "the key's set");
	f->seen[f->checked++] = rec->key.digest.value[0];

	if (f->checked == f->stop_after) {
		*f->stop = true;
	}

	return true;
}

// One job of n records, whose digests start 1, 2, ..., each read with the
// planned result, and the read returning 'status'.
static void
run_job(fake *f, recheck_job_result *res, uint32_t n, const as_status *results,
		as_status status, uint32_t rps, uint32_t stop_after)
{
	static volatile bool stop;
	recheck_rec recs[8];

	memset(recs, 0, sizeof(recs));

	for (uint32_t i = 0; i < n; i++) {
		recs[i].digest[0] = (uint8_t)(i + 1);
		strcpy(recs[i].set, "s");
		recs[i].has_gen = true;
		recs[i].gen = 7;
	}

	stop = false;
	*f = (fake){ .results = results, .status = status, .stop_after = stop_after,
			.stop = &stop };

	recheck_job job = { .recs = recs, .n = n, .ns = "test",
			.records_per_second = rps, .read = fake_read, .check = fake_check,
			.udata = f, .stop = &stop };

	recheck_run_job(&job, res);
}

// This test's build sets RECHECK_BATCH to 2, so a job of 3 or 4 records takes
// two reads. A record that can't be read is counted, with the first one's
// digest and status, and the others are still checked. A stop is seen at the
// next record, and skips the -L pause.
static void
test_job(void)
{
	fake f;
	recheck_job_result res;

	// The reads return BATCH_FAILED, as the client does when a record fails,
	// and fill the other rows.
	static const as_status mixed[] = { AEROSPIKE_OK,
			AEROSPIKE_ERR_RECORD_NOT_FOUND, AEROSPIKE_ERR_PARAM,
			AEROSPIKE_OK };

	run_job(&f, &res, 4, mixed, AEROSPIKE_BATCH_FAILED, 0, 0);
	expect(f.checked == 2 && f.seen[0] == 1 && f.seen[1] == 4, "mixed",
			"not the two records read");
	expect(res.not_found == 1, "mixed", "not found");
	expect(res.changed == 2, "mixed", "changed");
	expect(res.not_read == 1 && res.first_status == AEROSPIKE_ERR_PARAM &&
			res.first_digest[0] == 3, "mixed", "not read");
	expect(! res.stopped, "mixed", "stopped");

	// Every read fails: one node, or the whole cluster, timed out.
	static const as_status none[] = { AEROSPIKE_NO_RESPONSE,
			AEROSPIKE_NO_RESPONSE, AEROSPIKE_NO_RESPONSE };

	run_job(&f, &res, 3, none, AEROSPIKE_ERR_TIMEOUT, 0, 0);
	expect(f.checked == 0, "timeout", "a record checked");
	expect(res.not_read == 3 && res.first_status == AEROSPIKE_ERR_TIMEOUT &&
			res.first_digest[0] == 1, "timeout", "not read");

	// A stop during the first record's check.
	static const as_status ok[] = { AEROSPIKE_OK, AEROSPIKE_OK, AEROSPIKE_OK };

	run_job(&f, &res, 3, ok, AEROSPIKE_OK, 0, 1);
	expect(f.checked == 1 && res.stopped, "stop", "records checked after it");

	// The same at 1 record a second, which would pause 1 s after each.
	cf_clock start = cf_getms();

	run_job(&f, &res, 3, ok, AEROSPIKE_OK, 1, 1);
	expect(f.checked == 1 && res.stopped, "stop with -L 1",
			"records checked after it");
	expect(cf_getms() - start < 500, "stop with -L 1", "paused");
}

int
main(void)
{
	test_lines();
	test_load();
	test_key();
	test_max_recs();
	test_round_trip();
	test_job();

	printf("test_recheck: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
