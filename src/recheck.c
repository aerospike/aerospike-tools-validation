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

//==========================================================
// Includes.
//

#include <recheck.h>

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_b64.h>
#include <citrusleaf/cf_clock.h>

#include <utils.h>

//==========================================================
// Typedefs & constants.
//

// Nesting deeper than this in a skipped value is refused, so a hostile line
// can't recurse without bound.
#define MAX_NESTING 64

// A JSON string decoded to UTF-8, at most this long, which covers namespace,
// set and digest. A longer user key string is read with its own buffer.
#define SHORT_STR_SZ 256

// as_vector computes its list's size in 32 bits and doubles its capacity, so
// it holds at most this many records.
#ifndef RECHECK_MAX_RECS
#define RECHECK_MAX_RECS ((uint32_t)((UINT32_MAX / 2 + 1) / sizeof(recheck_rec)))
#endif

typedef struct json_in_s {
	const char *p;
	const char *end;
} json_in;

//==========================================================
// Local helpers.
//

static void
skip_ws(json_in *in)
{
	while (in->p < in->end && (*in->p == ' ' || *in->p == '\t' ||
			*in->p == '\r' || *in->p == '\n')) {
		in->p++;
	}
}

static bool
expect(json_in *in, char c)
{
	skip_ws(in);

	if (in->p < in->end && *in->p == c) {
		in->p++;
		return true;
	}

	return false;
}

static int
hex_val(char c)
{
	if (c >= '0' && c <= '9') {
		return c - '0';
	}

	if (c >= 'a' && c <= 'f') {
		return c - 'a' + 10;
	}

	if (c >= 'A' && c <= 'F') {
		return c - 'A' + 10;
	}

	return -1;
}

static bool
read_hex4(json_in *in, uint32_t *v)
{
	if (in->end - in->p < 4) {
		return false;
	}

	*v = 0;

	for (int i = 0; i < 4; i++) {
		int h = hex_val(in->p[i]);

		if (h < 0) {
			return false;
		}

		*v = *v << 4 | (uint32_t)h;
	}

	in->p += 4;
	return true;
}

// Appends code point 'cp' as UTF-8 to out, if it fits in out_sz - 1 bytes.
static bool
put_utf8(uint8_t *out, size_t out_sz, size_t *len, uint32_t cp)
{
	uint8_t b[4];
	size_t n;

	if (cp < 0x80) {
		b[0] = (uint8_t)cp;
		n = 1;
	}
	else if (cp < 0x800) {
		b[0] = (uint8_t)(0xc0 | cp >> 6);
		b[1] = (uint8_t)(0x80 | (cp & 0x3f));
		n = 2;
	}
	else if (cp < 0x10000) {
		b[0] = (uint8_t)(0xe0 | cp >> 12);
		b[1] = (uint8_t)(0x80 | (cp >> 6 & 0x3f));
		b[2] = (uint8_t)(0x80 | (cp & 0x3f));
		n = 3;
	}
	else {
		b[0] = (uint8_t)(0xf0 | cp >> 18);
		b[1] = (uint8_t)(0x80 | (cp >> 12 & 0x3f));
		b[2] = (uint8_t)(0x80 | (cp >> 6 & 0x3f));
		b[3] = (uint8_t)(0x80 | (cp & 0x3f));
		n = 4;
	}

	if (*len + n >= out_sz) {
		return false;
	}

	memcpy(out + *len, b, n);
	*len += n;
	return true;
}

// Reads a JSON string into out, NUL-terminated, decoding its escapes. Fails on
// a bad string, or one that doesn't fit in out_sz.
static bool
read_string(json_in *in, uint8_t *out, size_t out_sz, size_t *out_len)
{
	size_t len = 0;

	if (! expect(in, '"')) {
		return false;
	}

	while (in->p < in->end) {
		uint8_t c = (uint8_t)*in->p++;

		if (c == '"') {
			out[len] = 0;
			*out_len = len;
			return true;
		}

		if (c < 0x20) {
			return false;
		}

		if (c != '\\') {
			if (len + 1 >= out_sz) {
				return false;
			}

			out[len++] = c;
			continue;
		}

		if (in->p >= in->end) {
			return false;
		}

		char e = *in->p++;
		uint32_t cp;

		switch (e) {
		case '"': cp = '"'; break;
		case '\\': cp = '\\'; break;
		case '/': cp = '/'; break;
		case 'b': cp = '\b'; break;
		case 'f': cp = '\f'; break;
		case 'n': cp = '\n'; break;
		case 'r': cp = '\r'; break;
		case 't': cp = '\t'; break;
		case 'u':
			if (! read_hex4(in, &cp)) {
				return false;
			}

			// A surrogate pair is one code point; a lone surrogate is
			// U+FFFD.
			if (cp >= 0xd800 && cp <= 0xdbff && in->end - in->p >= 6 &&
					in->p[0] == '\\' && in->p[1] == 'u') {
				json_in lo_in = { in->p + 2, in->end };
				uint32_t lo;

				if (read_hex4(&lo_in, &lo) && lo >= 0xdc00 && lo <= 0xdfff) {
					cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00);
					in->p = lo_in.p;
				}
			}

			if (cp >= 0xd800 && cp <= 0xdfff) {
				cp = 0xfffd;
			}
			break;
		default:
			return false;
		}

		if (! put_utf8(out, out_sz, &len, cp)) {
			return false;
		}
	}

	return false;
}

// Skips a string without decoding it.
static bool
skip_string(json_in *in)
{
	if (! expect(in, '"')) {
		return false;
	}

	while (in->p < in->end) {
		char c = *in->p++;

		if (c == '"') {
			return true;
		}

		if (c == '\\') {
			if (in->p >= in->end) {
				return false;
			}

			in->p++;
		}
	}

	return false;
}

static bool
read_int(json_in *in, int64_t *v)
{
	skip_ws(in);

	const char *start = in->p;

	if (in->p < in->end && *in->p == '-') {
		in->p++;
	}

	if (in->p >= in->end || *in->p < '0' || *in->p > '9') {
		return false;
	}

	while (in->p < in->end && *in->p >= '0' && *in->p <= '9') {
		in->p++;
	}

	// A fraction or exponent makes it not an integer.
	if (in->p < in->end && (*in->p == '.' || *in->p == 'e' || *in->p == 'E')) {
		return false;
	}

	char buf[24];
	size_t n = (size_t)(in->p - start);

	if (n >= sizeof(buf)) {
		return false;
	}

	memcpy(buf, start, n);
	buf[n] = 0;
	errno = 0;

	long long ll = strtoll(buf, NULL, 10);

	if (errno != 0) {
		return false;
	}

	*v = (int64_t)ll;
	return true;
}

// Whether 'in' holds one whole JSON number and nothing else.
static bool
is_number(json_in in)
{
	const char *p = in.p;
	const char *end = in.end;

	if (p < end && *p == '-') {
		p++;
	}

	const char *digits = p;

	while (p < end && *p >= '0' && *p <= '9') {
		p++;
	}

	// No digits, or a leading zero.
	if (p == digits || (*digits == '0' && p - digits > 1)) {
		return false;
	}

	if (p < end && *p == '.') {
		digits = ++p;

		while (p < end && *p >= '0' && *p <= '9') {
			p++;
		}

		if (p == digits) {
			return false;
		}
	}

	if (p < end && (*p == 'e' || *p == 'E')) {
		p++;

		if (p < end && (*p == '+' || *p == '-')) {
			p++;
		}

		digits = p;

		while (p < end && *p >= '0' && *p <= '9') {
			p++;
		}

		if (p == digits) {
			return false;
		}
	}

	return p == end;
}

static bool
skip_value(json_in *in, uint32_t depth)
{
	if (depth > MAX_NESTING) {
		return false;
	}

	skip_ws(in);

	if (in->p >= in->end) {
		return false;
	}

	char c = *in->p;

	if (c == '"') {
		return skip_string(in);
	}

	if (c == '{' || c == '[') {
		char close = c == '{' ? '}' : ']';

		in->p++;

		if (expect(in, close)) {
			return true;
		}

		while (true) {
			if (c == '{') {
				if (! skip_string(in) || ! expect(in, ':')) {
					return false;
				}
			}

			if (! skip_value(in, depth + 1)) {
				return false;
			}

			if (expect(in, close)) {
				return true;
			}

			if (! expect(in, ',')) {
				return false;
			}
		}
	}

	static const char *const words[] = { "true", "false", "null" };

	for (uint32_t i = 0; i < 3; i++) {
		size_t n = strlen(words[i]);

		if ((size_t)(in->end - in->p) >= n && memcmp(in->p, words[i], n) == 0) {
			in->p += n;
			return true;
		}
	}

	// A number.
	const char *start = in->p;

	while (in->p < in->end && strchr("+-0123456789.eE", *in->p) != NULL &&
			*in->p != 0) {
		in->p++;
	}

	return in->p > start;
}

// Reads the user_key object: {"type": ..., "value": ...}.
static bool
read_user_key(json_in *in, recheck_rec *r)
{
	char type[16] = "";
	json_in value = { NULL, NULL };

	if (! expect(in, '{')) {
		return false;
	}

	if (expect(in, '}')) {
		return true;
	}

	while (true) {
		uint8_t name[SHORT_STR_SZ];
		size_t len;

		if (! read_string(in, name, sizeof(name), &len) || ! expect(in, ':')) {
			return false;
		}

		if (strcmp((char *)name, "type") == 0) {
			uint8_t t[SHORT_STR_SZ];

			if (! read_string(in, t, sizeof(t), &len) || len >= sizeof(type)) {
				return false;
			}

			memcpy(type, t, len + 1);
		}
		else {
			skip_ws(in);

			if (strcmp((char *)name, "value") == 0) {
				value.p = in->p;
			}

			if (! skip_value(in, 1)) {
				return false;
			}

			if (strcmp((char *)name, "value") == 0) {
				value.end = in->p;
			}
		}

		if (expect(in, '}')) {
			break;
		}

		if (! expect(in, ',')) {
			return false;
		}
	}

	if (value.p == NULL) {
		return false;
	}

	if (strcmp(type, "integer") == 0) {
		// jq before 1.7 prints an integer past 2^53 as a double, such as
		// 9.223372036854776e18. The digest picks the record, so a number that
		// isn't a 64-bit integer drops the key, as a float key is dropped,
		// rather than stopping the run. Any other value is a bad key.
		if (! is_number(value)) {
			return false;
		}

		r->key_type = read_int(&value, &r->key_int) ? RECHECK_KEY_INTEGER :
				RECHECK_KEY_NONE;
		return true;
	}

	if (strcmp(type, "float") == 0) {
		// The report writes a key JSON can't hold as null. Either way, a
		// float key is only repeated as no key.
		r->key_type = RECHECK_KEY_FLOAT;
		return true;
	}

	if (strcmp(type, "string") == 0 || strcmp(type, "bytes") == 0) {
		size_t cap = (size_t)(value.end - value.p) + 1;
		uint8_t *buf = cf_malloc(cap);
		size_t len;

		if (buf == NULL || ! read_string(&value, buf, cap, &len)) {
			cf_free(buf);
			return false;
		}

		if (strcmp(type, "string") == 0) {
			r->key_type = RECHECK_KEY_STRING;
			r->key_buf = buf;
			r->key_sz = (uint32_t)len;
			return true;
		}

		uint32_t dec_sz = cf_b64_decoded_buf_size((uint32_t)len);
		uint8_t *dec = cf_malloc(dec_sz == 0 ? 1 : dec_sz);
		uint32_t dec_len = 0;

		// The report writes an empty key as "", which the decoder refuses.
		if (dec == NULL || (len != 0 && ! cf_b64_validate_and_decode(
				(char *)buf, (uint32_t)len, dec, &dec_len))) {
			cf_free(buf);
			cf_free(dec);
			return false;
		}

		cf_free(buf);
		r->key_type = RECHECK_KEY_BYTES;
		r->key_buf = dec;
		r->key_sz = dec_len;
		return true;
	}

	return false;
}

// A set name in base64: its bytes, fewer than AS_SET_MAX_SIZE, and no NUL.
static bool
read_set_b64(json_in *in, char set[AS_SET_MAX_SIZE])
{
	uint8_t text[SHORT_STR_SZ];
	size_t len;
	uint8_t dec[SHORT_STR_SZ];
	uint32_t dec_len = 0;

	if (! read_string(in, text, sizeof(text), &len) || len == 0 ||
			cf_b64_decoded_buf_size((uint32_t)len) > sizeof(dec) ||
			! cf_b64_validate_and_decode((char *)text, (uint32_t)len, dec,
					&dec_len) ||
			dec_len == 0 || dec_len >= AS_SET_MAX_SIZE ||
			memchr(dec, 0, dec_len) != NULL) {
		return false;
	}

	memcpy(set, dec, dec_len);
	set[dec_len] = '\0';
	return true;
}

static void
rec_free(recheck_rec *r)
{
	cf_free(r->key_buf);
	r->key_buf = NULL;
	r->key_sz = 0;
	r->key_type = RECHECK_KEY_NONE;
}

// By digest, then by the order of the lines, so a sort keeps the first line
// of a digest first.
static int
rec_cmp(const void *a, const void *b)
{
	const recheck_rec *ra = a;
	const recheck_rec *rb = b;
	int c = memcmp(ra->digest, rb->digest, sizeof(as_digest_value));

	if (c != 0) {
		return c;
	}

	return ra->line < rb->line ? -1 : ra->line > rb->line;
}

// Replaces each byte of s that isn't printable ASCII with '?', so text from a
// report line can't send escape sequences to the terminal.
static void
printable(char *s)
{
	for (; *s != '\0'; s++) {
		if (*s < ' ' || *s > '~') {
			*s = '?';
		}
	}
}

//==========================================================
// Public API.
//

bool
recheck_parse_line(const char *line, size_t len, const char *ns,
		recheck_rec *out, char *why, size_t why_sz)
{
	json_in in = { line, line + len };
	bool has_version = false;
	bool has_ns = false;
	bool has_digest = false;
	// The set as text, whose bytes that weren't UTF-8 the report replaced, and
	// as set_b64, the bytes themselves, which the report adds for such a set.
	uint8_t set_text[SHORT_STR_SZ];
	size_t set_text_len = 0;
	bool has_set_text = false;
	bool has_set_b64 = false;

	memset(out, 0, sizeof(*out));

	if (! expect(&in, '{')) {
		snprintf(why, why_sz, "not a JSON object");
		return false;
	}

	if (! expect(&in, '}')) {
		while (true) {
			uint8_t name[SHORT_STR_SZ];
			size_t n;

			if (! read_string(&in, name, sizeof(name), &n) ||
					! expect(&in, ':')) {
				snprintf(why, why_sz, "not a JSON object");
				goto fail;
			}

			skip_ws(&in);

			const char *key = (const char *)name;
			bool ok = true;

			if (strcmp(key, "version") == 0) {
				int64_t v;

				ok = read_int(&in, &v);

				if (ok && v != 1) {
					snprintf(why, why_sz, "report version %lld, not 1",
							(long long)v);
					goto fail;
				}

				has_version = ok;
			}
			else if (strcmp(key, "namespace") == 0) {
				uint8_t s[SHORT_STR_SZ];

				ok = read_string(&in, s, sizeof(s), &n);

				if (ok && strcmp((char *)s, ns) != 0) {
					snprintf(why, why_sz, "namespace %.64s, not %s", s, ns);
					goto fail;
				}

				has_ns = ok;
			}
			else if (strcmp(key, "set") == 0) {
				ok = read_string(&in, set_text, sizeof(set_text),
						&set_text_len);
				has_set_text = ok;
			}
			else if (strcmp(key, "set_b64") == 0) {
				ok = read_set_b64(&in, out->set);
				has_set_b64 = ok;
			}
			else if (strcmp(key, "digest") == 0) {
				uint8_t s[SHORT_STR_SZ];

				ok = read_string(&in, s, sizeof(s), &n) &&
						n == 2 * sizeof(as_digest_value);

				for (size_t i = 0; ok && i < sizeof(as_digest_value); i++) {
					int hi = hex_val((char)s[2 * i]);
					int lo = hex_val((char)s[2 * i + 1]);

					ok = hi >= 0 && lo >= 0;

					if (ok) {
						out->digest[i] = (uint8_t)(hi << 4 | lo);
					}
				}

				has_digest = ok;
			}
			else if (strcmp(key, "generation") == 0) {
				int64_t v;

				ok = read_int(&in, &v) && v >= 0 && v <= UINT32_MAX;
				out->gen = (uint32_t)v;
				out->has_gen = ok;
			}
			else if (strcmp(key, "user_key") == 0) {
				rec_free(out);
				ok = read_user_key(&in, out);
			}
			else {
				ok = skip_value(&in, 1);
			}

			if (! ok) {
				snprintf(why, why_sz, "bad %.32s", key);
				goto fail;
			}

			if (expect(&in, '}')) {
				break;
			}

			if (! expect(&in, ',')) {
				snprintf(why, why_sz, "not a JSON object");
				goto fail;
			}
		}
	}

	skip_ws(&in);

	if (in.p != in.end) {
		snprintf(why, why_sz, "text after the object");
		goto fail;
	}

	if (! has_version || ! has_ns || ! has_digest) {
		snprintf(why, why_sz, "no %s", ! has_version ? "version" :
				! has_ns ? "namespace" : "digest");
		goto fail;
	}

	if (has_set_text && ! has_set_b64) {
		if (set_text_len >= AS_SET_MAX_SIZE) {
			snprintf(why, why_sz, "bad set");
			goto fail;
		}

		memcpy(out->set, set_text, set_text_len + 1);
	}

	return true;

fail:
	rec_free(out);
	return false;
}

bool
recheck_load(FILE *fp, const char *name, const char *ns, as_vector *recs)
{
	char *line = NULL;
	size_t cap = 0;
	ssize_t n;
	uint64_t line_no = 0;
	bool ok = true;

	while ((n = getline(&line, &cap, fp)) >= 0) {
		line_no++;

		size_t len = (size_t)n;

		while (len != 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
			len--;
		}

		bool blank = true;

		for (size_t i = 0; i < len && blank; i++) {
			blank = line[i] == ' ' || line[i] == '\t';
		}

		if (blank) {
			continue;
		}

		recheck_rec r;
		char why[RECHECK_WHY_SZ];

		if (! recheck_parse_line(line, len, ns, &r, why, sizeof(why))) {
			printable(why);
			err("%s line %" PRIu64 ": %s", name, line_no, why);
			ok = false;
			break;
		}

		if (recs->size >= RECHECK_MAX_RECS) {
			err("%s line %" PRIu64 ": the report has more than %" PRIu32
					" lines; recheck it in parts", name, line_no,
					(uint32_t)RECHECK_MAX_RECS);
			rec_free(&r);
			ok = false;
			break;
		}

		r.line = recs->size;
		as_vector_append(recs, &r);
	}

	if (ok && (ferror(fp) || ! feof(fp))) {
		err_code("Error while reading %s", name);
		ok = false;
	}

	free(line);

	if (! ok) {
		return false;
	}

	// Sorted in place by digest, each digest once. The line order breaks
	// ties, so the first line of a digest is the one kept.
	uint32_t size = recs->size;
	recheck_rec *list = (recheck_rec *)recs->list;

	qsort(list, size, sizeof(recheck_rec), rec_cmp);

	uint32_t out = 0;

	for (uint32_t i = 0; i < size; i++) {
		if (out != 0 && memcmp(list[i].digest, list[out - 1].digest,
				sizeof(as_digest_value)) == 0) {
			rec_free(&list[i]);
			continue;
		}

		list[out++] = list[i];
	}

	recs->size = out;

	return true;
}

void
recheck_destroy(as_vector *recs)
{
	for (uint32_t i = 0; i < recs->size; i++) {
		rec_free(as_vector_get(recs, i));
	}

	as_vector_destroy(recs);
}

void
recheck_key(const recheck_rec *r, const char *ns, as_key *key)
{
	as_key_init_digest(key, ns, r->set, r->digest);

	// The key doesn't own the value: 'r' does.
	switch (r->key_type) {
	case RECHECK_KEY_INTEGER:
		as_integer_init(&key->value.integer, r->key_int);
		key->valuep = &key->value;
		break;
	case RECHECK_KEY_STRING:
		as_string_init_wlen(&key->value.string, (char *)r->key_buf, r->key_sz,
				false);
		key->valuep = &key->value;
		break;
	case RECHECK_KEY_BYTES:
		as_bytes_init_wrap(&key->value.bytes, r->key_buf, r->key_sz, false);
		key->valuep = &key->value;
		break;
	default:
		break;
	}

	// The digest picks the record, but the key's value is sent with a fix's
	// write when the client config asks for send_key, and it's repeated in the
	// report. So a key that isn't the one the digest was made from, as on an
	// edited line, is dropped.
	if (key->valuep != NULL) {
		as_key check = *key;

		check.digest.init = false;

		as_digest *digest = as_key_digest(&check);

		if (digest == NULL ||
				memcmp(digest->value, r->digest, AS_DIGEST_VALUE_SIZE) != 0) {
			key->valuep = NULL;
		}
	}
}

void
recheck_run_job(const recheck_job *job, recheck_job_result *res)
{
	uint32_t rps = job->records_per_second;
	uint32_t step = rps != 0 && rps < RECHECK_BATCH ? rps : RECHECK_BATCH;

	memset(res, 0, sizeof(*res));

	for (uint32_t off = 0; off < job->n; off += step) {
		if (*job->stop) {
			res->stopped = true;
			break;
		}

		uint32_t k = job->n - off < step ? job->n - off : step;
		const recheck_rec *recs = job->recs + off;
		cf_clock start = cf_getms();
		as_batch_records *batch = as_batch_records_create(k);

		for (uint32_t i = 0; i < k; i++) {
			as_batch_read_record *r = as_batch_read_reserve(batch);

			as_key_init_digest(&r->key, job->ns, recs[i].set, recs[i].digest);
			r->read_all_bins = true;
			// A row the read doesn't reach, as when a node times out, would
			// otherwise read as an empty record.
			r->result = AEROSPIKE_NO_RESPONSE;
		}

		as_error ae;

		as_error_reset(&ae);

		// With one record or node failing, the read returns an error but
		// fills the other rows, so its rows are what count.
		as_status status = job->read(job->udata, &ae, batch);

		for (uint32_t i = 0; i < k; i++) {
			as_batch_read_record *r = as_vector_get(&batch->list, i);
			const recheck_rec *want = &recs[i];

			if (*job->stop) {
				res->stopped = true;
				break;
			}

			if (r->result == AEROSPIKE_ERR_RECORD_NOT_FOUND) {
				res->not_found++;
				continue;
			}

			if (r->result != AEROSPIKE_OK) {
				if (res->not_read++ == 0) {
					res->first_status = r->result == AEROSPIKE_NO_RESPONSE &&
							status != AEROSPIKE_OK ? status : r->result;
					memcpy(res->first_digest, want->digest,
							sizeof(as_digest_value));
				}

				continue;
			}

			if (want->has_gen && r->record.gen != want->gen) {
				res->changed++;
			}

			// The record's key: its namespace, set and digest, and the user
			// key the report had, so its report line can repeat it.
			as_key saved = r->record.key;

			recheck_key(want, job->ns, &r->record.key);

			if (! job->check(job->udata, &r->record)) {
				res->stopped = true;
			}

			r->record.key = saved;

			if (res->stopped) {
				break;
			}
		}

		as_batch_records_destroy(batch);

		if (res->stopped || *job->stop) {
			res->stopped = true;
			break;
		}

		// k records at rps a second take k * 1000 / rps ms.
		if (rps != 0) {
			uint64_t want_ms = (uint64_t)k * 1000 / rps;
			uint64_t took_ms = cf_getms() - start;

			if (took_ms < want_ms) {
				usleep((useconds_t)((want_ms - took_ms) * 1000));
			}
		}
	}
}
