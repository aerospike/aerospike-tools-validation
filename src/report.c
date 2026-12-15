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

#include <report.h>

#include <inttypes.h>
#include <math.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <aerospike/as_bytes.h>
#include <aerospike/as_double.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_partition.h>
#include <aerospike/as_string.h>
#include <citrusleaf/cf_b64.h>

#include <utils.h>


//==========================================================
// Typedefs & constants.
//

#define N_PARTITIONS 4096


//==========================================================
// Globals.
//

static const char *const LABELS[N_LABELS] = {
	[LABEL_ORDER] = "Order",
	[LABEL_PADDING] = "Padding",
	[LABEL_DUP_KEYS] = "Has duplicate keys",
	[LABEL_NON_STORAGE] = "Has non-storage",
	[LABEL_INVALID_KEYS] = "Invalid Keys",
	[LABEL_CORRUPTED] = "Corrupted",
	[LABEL_DEPTH_OVER] = "Rejected by server 8.2+",
	[LABEL_DEPTH_EMPTY_OVER] = "Only via empty lists/maps",
	[LABEL_MALFORMED_VECTOR] = "Malformed vector",
	[LABEL_CDT_VECTOR] = "List/Map bins with vector bytes",
	[LABEL_LANG_BLOB] = "Language blob",
	[LABEL_CDT_LANG] = "List/Map bins with language blobs"
};

static const char *const FIXES[] = {
	[FIX_FIXED] = "fixed",
	[FIX_FAILED] = "failed",
	[FIX_SKIPPED] = "skipped"
};


//==========================================================
// Line building.
//

static void *
checked_realloc(void *p, size_t sz)
{
	void *q = realloc(p, sz);

	if (q == NULL) {
		err("Error while allocating %zu bytes for the report", sz);
		exit(EXIT_FAILURE);
	}

	return q;
}

static void
line_reserve(report_line *line, size_t n)
{
	if (line->len + n <= line->cap) {
		return;
	}

	size_t cap = line->cap == 0 ? 512 : line->cap;

	while (cap < line->len + n) {
		cap *= 2;
	}

	line->buf = checked_realloc(line->buf, cap);
	line->cap = cap;
}

static void
line_append(report_line *line, const char *s, size_t n)
{
	line_reserve(line, n);
	memcpy(line->buf + line->len, s, n);
	line->len += n;
}

static void
line_str(report_line *line, const char *s)
{
	line_append(line, s, strlen(s));
}

static void __attribute__ ((format (printf, 2, 3)))
line_printf(report_line *line, const char *format, ...)
{
	char tmp[64];
	va_list args;

	va_start(args, format);
	int n = vsnprintf(tmp, sizeof(tmp), format, args);
	va_end(args);

	if (n < 0) {
		return;
	}

	if ((size_t)n < sizeof(tmp)) {
		line_append(line, tmp, (size_t)n);
		return;
	}

	line_reserve(line, (size_t)n + 1);
	va_start(args, format);
	vsnprintf(line->buf + line->len, (size_t)n + 1, format, args);
	va_end(args);
	line->len += (size_t)n;
}

// The length of the well-formed UTF-8 sequence at s, or 0 if there is none.
static size_t
utf8_len(const uint8_t *s, size_t n)
{
	uint8_t b = s[0];
	size_t len;
	uint8_t lo = 0x80;
	uint8_t hi = 0xbf;

	if (b >= 0xc2 && b <= 0xdf) {
		len = 2;
	}
	else if (b >= 0xe0 && b <= 0xef) {
		len = 3;
		lo = b == 0xe0 ? 0xa0 : 0x80; // no overlong forms
		hi = b == 0xed ? 0x9f : 0xbf; // no surrogates
	}
	else if (b >= 0xf0 && b <= 0xf4) {
		len = 4;
		lo = b == 0xf0 ? 0x90 : 0x80; // no overlong forms
		hi = b == 0xf4 ? 0x8f : 0xbf; // nothing past U+10FFFF
	}
	else {
		return 0;
	}

	if (n < len || s[1] < lo || s[1] > hi) {
		return 0;
	}

	for (size_t i = 2; i < len; i++) {
		if (s[i] < 0x80 || s[i] > 0xbf) {
			return 0;
		}
	}

	return len;
}

// A JSON string, escaped per RFC 8259. A byte that doesn't start well-formed
// UTF-8 becomes U+FFFD, so the line stays valid UTF-8.
static void
line_json_str(report_line *line, const char *s, size_t n)
{
	const uint8_t *p = (const uint8_t *)s;
	const uint8_t *end = p + n;

	line_append(line, "\"", 1);

	while (p < end) {
		uint8_t c = *p;

		if (c >= 0x80) {
			size_t len = utf8_len(p, (size_t)(end - p));

			if (len == 0) {
				line_str(line, "\\ufffd");
				p++;
			}
			else {
				line_append(line, (const char *)p, len);
				p += len;
			}

			continue;
		}

		switch (c) {
		case '"':
			line_str(line, "\\\"");
			break;
		case '\\':
			line_str(line, "\\\\");
			break;
		case '\b':
			line_str(line, "\\b");
			break;
		case '\f':
			line_str(line, "\\f");
			break;
		case '\n':
			line_str(line, "\\n");
			break;
		case '\r':
			line_str(line, "\\r");
			break;
		case '\t':
			line_str(line, "\\t");
			break;
		default:
			if (c < 0x20) {
				line_printf(line, "\\u%04x", c);
			}
			else {
				line_append(line, (const char *)p, 1);
			}
			break;
		}

		p++;
	}

	line_append(line, "\"", 1);
}

// Base64, RFC 4648 standard alphabet with padding, in quotes.
static void
line_b64(report_line *line, const uint8_t *data, uint32_t sz)
{
	uint32_t enc_sz = cf_b64_encoded_len(sz);

	line_append(line, "\"", 1);
	line_reserve(line, enc_sz);

	if (sz != 0) {
		cf_b64_encode(data, sz, line->buf + line->len);
	}

	line->len += enc_sz;
	line_append(line, "\"", 1);
}

static const char *
type_str(uint8_t particle_type)
{
	switch (particle_type) {
	case AS_BYTES_LIST:
		return "list";
	case AS_BYTES_MAP:
		return "map";
	case AS_BYTES_VECTOR:
		return "vector";
	default:
		return is_lang_blob_type(particle_type) ? "language_blob" : "blob";
	}
}

// The user key, when the record stores it.
static void
line_user_key(report_line *line, const as_record *rec)
{
	const as_val *v = (const as_val *)rec->key.valuep;

	if (v == NULL) {
		return;
	}

	switch (as_val_type(v)) {
	case AS_INTEGER:
		line_printf(line, ",\"user_key\":{\"type\":\"integer\",\"value\":%" PRId64 "}",
				as_integer_get((const as_integer *)v));
		break;
	case AS_DOUBLE: {
		double d = as_double_get((const as_double *)v);

		line_str(line, ",\"user_key\":{\"type\":\"float\",\"value\":");

		// JSON has no infinity or NaN.
		if (isfinite(d)) {
			line_printf(line, "%.17g}", d);
		}
		else {
			line_str(line, "null}");
		}
		break;
	}
	case AS_STRING: {
		const as_string *s = (const as_string *)v;

		line_str(line, ",\"user_key\":{\"type\":\"string\",\"value\":");
		line_json_str(line, s->value, as_string_len((as_string *)s));
		line_str(line, "}");
		break;
	}
	case AS_BYTES: {
		const as_bytes *b = (const as_bytes *)v;

		line_str(line, ",\"user_key\":{\"type\":\"bytes\",\"value\":");
		line_b64(line, b->value, b->size);
		line_str(line, "}");
		break;
	}
	default:
		break;
	}
}


//==========================================================
// Public API.
//

void
report_destroy(record_report *rr)
{
	for (uint32_t i = 0; i < rr->n_bins; i++) {
		free(rr->bins[i].data);
	}

	free(rr->bins);
	*rr = (record_report){ 0 };
}

finding *
report_add(record_report *rr, const as_bin *bin, finding_label label,
		bool fixable)
{
	bin_report *br = NULL;

	for (uint32_t i = 0; i < rr->n_bins; i++) {
		if (rr->bins[i].bin == bin) {
			br = &rr->bins[i];
			break;
		}
	}

	if (br == NULL) {
		if (rr->n_bins == rr->cap) {
			rr->cap = rr->cap == 0 ? 2 : rr->cap * 2;
			rr->bins = checked_realloc(rr->bins, sizeof(bin_report) * rr->cap);
		}

		as_bytes *b = (as_bytes *)bin->valuep;

		br = &rr->bins[rr->n_bins++];
		*br = (bin_report){ .bin = bin,
				.particle_type = (uint8_t)as_bytes_get_type(b),
				.size = as_bytes_size(b) };
	}

	if (br->n_findings == REPORT_MAX_BIN_FINDINGS) {
		return NULL;
	}

	finding *f = &br->findings[br->n_findings++];

	*f = (finding){ .label = label, .fixable = fixable };

	return f;
}

finding *
report_find(record_report *rr, const as_bin *bin, finding_label label)
{
	for (uint32_t i = 0; i < rr->n_bins; i++) {
		bin_report *br = &rr->bins[i];

		if (br->bin != bin) {
			continue;
		}

		for (uint32_t j = 0; j < br->n_findings; j++) {
			if (br->findings[j].label == label) {
				return &br->findings[j];
			}
		}

		return NULL;
	}

	return NULL;
}

void
report_set_fix(finding *f, fix_result fix, const char *reason)
{
	f->fix = fix;
	f->reason[0] = 0;

	if (reason != NULL && (fix == FIX_FAILED || fix == FIX_SKIPPED)) {
		snprintf(f->reason, sizeof(f->reason), "%s", reason);
	}
}

void
report_status_reason(as_status status, const char *message, char *out,
		size_t out_sz)
{
	if (status == AEROSPIKE_ERR_RECORD_GENERATION ||
			status == AEROSPIKE_ERR_RECORD_NOT_FOUND) {
		snprintf(out, out_sz, "record changed since it was read");
		return;
	}

	// Client-side failures, such as timeouts, land here too.
	snprintf(out, out_sz, "error %d: %s", status, message);
}

void
report_copy_data(record_report *rr)
{
	for (uint32_t i = 0; i < rr->n_bins; i++) {
		bin_report *br = &rr->bins[i];
		as_bytes *b = (as_bytes *)br->bin->valuep;

		if (br->data != NULL || br->size == 0) {
			continue;
		}

		br->data = checked_realloc(NULL, br->size);
		memcpy(br->data, as_bytes_get(b), br->size);
	}
}

void
report_time(char out[REPORT_TIME_SZ])
{
	time_t now = time(NULL);
	struct tm tm;

	gmtime_r(&now, &tm);
	strftime(out, REPORT_TIME_SZ, "%Y-%m-%dT%H:%M:%SZ", &tm);
}

const char *
report_label(const finding *f, char *out, size_t out_sz)
{
	switch (f->label) {
	case LABEL_MALFORMED_VECTOR:
		snprintf(out, out_sz, "%s: %s", LABELS[f->label],
				vector_result_str(f->rule));
		return out;
	case LABEL_LANG_BLOB:
		snprintf(out, out_sz, "%s: %s", LABELS[f->label],
				lang_blob_str(f->lang));
		return out;
	default:
		return LABELS[f->label];
	}
}

void
report_format(report_line *line, const as_record *rec,
		const record_report *rr, const char *detected_at, bool include_data)
{
	const uint8_t *digest = rec->key.digest.value;

	line_printf(line, "{\"version\":%d,\"detected_at\":", REPORT_VERSION);
	line_json_str(line, detected_at, strlen(detected_at));
	line_str(line, ",\"namespace\":");
	line_json_str(line, rec->key.ns, strlen(rec->key.ns));

	if (rec->key.set[0] != 0) {
		line_str(line, ",\"set\":");
		line_json_str(line, rec->key.set, strlen(rec->key.set));
	}

	line_printf(line, ",\"partition\":%u,\"digest\":\"",
			as_partition_getid(digest, N_PARTITIONS));

	for (uint32_t i = 0; i < AS_DIGEST_VALUE_SIZE; i++) {
		line_printf(line, "%02x", digest[i]);
	}

	line_str(line, "\"");
	line_user_key(line, rec);
	line_printf(line, ",\"generation\":%u,\"bins\":[", rr->gen);

	for (uint32_t i = 0; i < rr->n_bins; i++) {
		const bin_report *br = &rr->bins[i];

		line_str(line, i == 0 ? "{\"name\":" : ",{\"name\":");
		line_json_str(line, br->bin->name, strlen(br->bin->name));
		line_printf(line, ",\"type\":\"%s\",\"particle_type\":%u,\"size\":%u,"
				"\"findings\":[", type_str(br->particle_type), br->particle_type,
				br->size);

		for (uint32_t j = 0; j < br->n_findings; j++) {
			const finding *f = &br->findings[j];
			char label[64];

			const char *s = report_label(f, label, sizeof(label));

			line_str(line, j == 0 ? "{\"label\":" : ",{\"label\":");
			line_json_str(line, s, strlen(s));
			line_str(line, f->fixable ? ",\"fixable\":true" : ",\"fixable\":false");

			if (f->fix != FIX_NONE) {
				line_printf(line, ",\"fix\":\"%s\"", FIXES[f->fix]);

				if (f->fix != FIX_FIXED) {
					line_str(line, ",\"reason\":");
					line_json_str(line, f->reason, strlen(f->reason));
				}
			}

			line_str(line, "}");
		}

		line_str(line, "]");

		if (include_data) {
			line_str(line, ",\"data\":");
			line_b64(line, br->data, br->data != NULL ? br->size : 0);
		}

		line_str(line, "}");
	}

	line_str(line, "]}\n");

	// A NUL after the line, not counted in its length.
	line_reserve(line, 1);
	line->buf[line->len] = 0;
}

void
report_line_free(report_line *line)
{
	free(line->buf);
	*line = (report_line){ 0 };
}
