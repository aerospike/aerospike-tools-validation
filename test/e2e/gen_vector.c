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

// The vector data for test/e2e/vector.sh: particle type 16 bins, one per
// vector check rule, and lists/maps holding bytes with subtype 16.
//
//   load      writes the records, and prints what asvalidation should report
//             for them: EXPECT, RULES, FLAGGED, FINDING and DATA lines
//   verify    checks the stored records against what was loaded (--unfixed)
//             or what --vector-fix should leave (--fixed)
//   gencheck  runs record_check() on records read back from the server, some
//             changed in memory first, to check the fixes against a real
//             server: the generation check, the list fix waiting for the
//             vector fix, the retries after a refused write, the bins it can't
//             fix, and what the vector-only mode skips. It leaves one record,
//             gc-left, holding a vector in an ordered list, which no fix
//             changes.
//   lang      writes language-specific blobs to set lang: a bin of each
//             particle type 7 to 12, lists/maps holding them, one in an
//             ordered list, one as a map key, and one beside vector bytes,
//             and prints FLAGGED, FINDING, DATA and LANG lines for them
//   lang-verify  checks the language blob records as loaded (--unfixed), or
//             as --language-blob-fix and --vector-fix leave them (--fixed)
//   bulk      writes -r flagged records of about 60 KB each, to set vec-bulk
//   deep      writes one list nested past 64 levels only through empty lists,
//             to set vec-deep
//
// --no-type16 says the server refuses particle type 16 (servers before 7.0),
// --no-bool that it refuses booleans (servers before 5.6), and --any-map-key
// that it stores any map key (servers before 7.1). A record
// holding what the server refuses must be refused, and the rest stored.

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_hll_operations.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_partition.h>
#include <aerospike/as_record.h>
#include <citrusleaf/cf_b64.h>

#include <backup.h>
#include <record_check.h>
#include <report.h>
#include <vector_check.h>

#include "../unit/test_buf.h"

//==========================================================
// Typedefs & constants.
//

#define SET "vec"
#define TTL 86400
#define MAX_BINS 6

enum {
	FLOAT16 = 1,
	INT32 = 2,
	FLOAT = 3,
	DOUBLE = 4
};

typedef enum {
	BIN_CLEAN, // not reported, left alone
	BIN_VALID, // a valid type-16 vector, left alone
	BIN_MALFORMED, // a malformed type-16 vector, rewritten as a blob
	BIN_CDT, // a list/map holding vector bytes, patched
	BIN_CDT_KEY, // a map with a vector key, reported but never changed
	BIN_INT,
	BIN_BOOL,
	BIN_HLL // an empty HyperLogLog, left alone
} bin_class;

typedef struct tbin_s {
	const char *name;
	bin_class cls;
	as_bytes_type type;
	vector_result rule; // BIN_VALID and BIN_MALFORMED
	tbuf orig; // as loaded
	tbuf fixed; // BIN_CDT: as --vector-fix should leave it
	int64_t ival;
} tbin;

typedef struct trec_s {
	const char *key;
	uint32_t n_bins;
	tbin bins[MAX_BINS];
} trec;

typedef void (*cdt_builder)(tbuf *tb, uint8_t sub);

// The values gencheck's scenarios store and expect.
typedef struct gc_data_s {
	tbuf v_size; // a malformed vector: wrong size
	tbuf v_non_finite; // a malformed vector: +Inf
	tbuf ok; // a valid vector
	tbuf l_orig; // a list holding vector bytes
	tbuf l_fixed; // that list fixed
	tbuf m_orig; // a map holding vector bytes
	tbuf m_fixed; // that map fixed
	tbuf clean; // a list without vectors
	tbuf ordered; // an ordered list holding vector bytes
	tbuf sorted; // an ordered list, [1, 2]
	tbuf sorted_other; // another, [3, 4]
	tbuf swapped; // an ordered list out of order, [2, 1]
	tbuf swapped_vec; // one holding vector bytes, [vector, 1]
} gc_data;

static trec g_recs[64];
static uint32_t g_n_recs;
static bool g_no_type16;
static bool g_no_bool;
static bool g_any_map_key;
static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Buffer and msgpack helpers.
//

static void
mp_list(tbuf *tb, uint8_t n)
{
	tb_u8(tb, (uint8_t)(0x90 | n));
}

static void
mp_map(tbuf *tb, uint8_t n)
{
	tb_u8(tb, (uint8_t)(0x80 | n));
}

static void
mp_int(tbuf *tb, uint8_t v)
{
	tb_u8(tb, v & 0x7f);
}

// A string/blob: the shortest msgpack header, as clients write it and servers
// store it, then the Aerospike subtype byte, then the data. Servers rewrite
// longer headers to the shortest, so the stored bytes would differ.
static void
mp_raw(tbuf *tb, uint8_t sub, const uint8_t *data, uint32_t sz)
{
	uint32_t len = sz + 1;

	if (len < 32) {
		tb_u8(tb, (uint8_t)(0xa0 | len));
	}
	else if (len < 256) {
		tb_u8(tb, 0xd9);
		tb_u8(tb, (uint8_t)len);
	}
	else {
		tb_u8(tb, 0xda);
		tb_be(tb, len, 2);
	}

	tb_u8(tb, sub);
	tb_raw(tb, data, sz);
}

static void
mp_str(tbuf *tb, const char *s)
{
	mp_raw(tb, AS_BYTES_STRING, (const uint8_t *)s, (uint32_t)strlen(s));
}

// A vector whose header has version 'version', element type 'type' and 'dims'
// dimensions, followed by 'n' elements that each hold 'bits'. An unknown
// element type takes 4 bytes per element.
static void
vec(tbuf *tb, uint8_t version, uint8_t type, uint32_t dims, uint32_t n,
		uint64_t bits)
{
	uint32_t esz = type == FLOAT16 ? 2 : type == DOUBLE ? 8 : 4;

	tb_u8(tb, version);
	tb_u8(tb, type);
	tb_le(tb, dims, 4);

	for (uint32_t i = 0; i < n; i++) {
		tb_le(tb, bits, esz);
	}
}

// A valid float vector of 'dims' dimensions, all 1.0. With subtype 16 a
// list/map may not hold it; with subtype 4 it's a plain blob. One dimension
// takes a fixraw header, 8 an 8-bit length and 64 a 16-bit length.
static void
mp_vec(tbuf *tb, uint8_t sub, uint32_t dims)
{
	tbuf v = { 0 };

	vec(&v, 1, FLOAT, dims, dims, 0x3f800000);
	mp_raw(tb, sub, v.buf, v.sz);
	tb_free(&v);
}


//==========================================================
// Data set helpers.
//

static void
cdt_list_d1(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 3);
	mp_int(tb, 1);
	mp_vec(tb, sub, 1);
	mp_str(tb, "s");
}

static void
cdt_list_d2(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 1);
	mp_list(tb, 2);
	mp_vec(tb, sub, 8);
	mp_int(tb, 2);
}

static void
cdt_list_d5(tbuf *tb, uint8_t sub)
{
	for (uint32_t i = 0; i < 5; i++) {
		mp_list(tb, 1);
	}

	mp_vec(tb, sub, 64);
}

static void
cdt_map_d1(tbuf *tb, uint8_t sub)
{
	mp_map(tb, 1);
	mp_str(tb, "a");
	mp_vec(tb, sub, 1);
}

static void
cdt_map_d3(tbuf *tb, uint8_t sub)
{
	mp_map(tb, 1);
	mp_str(tb, "a");
	mp_map(tb, 1);
	mp_str(tb, "b");
	mp_list(tb, 1);
	mp_vec(tb, sub, 8);
}

// Three vectors in one bin, around a plain blob.
static void
cdt_multi(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 2);
	mp_map(tb, 2);
	mp_int(tb, 1);
	mp_vec(tb, sub, 1);
	mp_int(tb, 2);
	mp_vec(tb, AS_BYTES_BLOB, 8);
	mp_list(tb, 1);
	mp_vec(tb, sub, 64);
}

// Only blobs and strings. The byte 16 appears in them, but never as a subtype.
static void
cdt_clean(tbuf *tb, uint8_t sub)
{
	(void)sub;

	static const uint8_t data[] = { 0x10, 0x10 };

	mp_list(tb, 3);
	mp_raw(tb, AS_BYTES_BLOB, data, sizeof(data));
	mp_str(tb, "s");
	mp_map(tb, 1);
	mp_int(tb, 1);
	mp_vec(tb, AS_BYTES_BLOB, 8);
}

// A vector as a map key, which only servers before 7.1 store.
static void
cdt_vector_key(tbuf *tb, uint8_t sub)
{
	(void)sub;

	mp_map(tb, 1);
	mp_vec(tb, AS_BYTES_VECTOR, 1);
	mp_int(tb, 1);
}

// The same key inside a list, [{vector: 1}], which exit code 5 counts under
// the lists.
static void
cdt_list_vector_key(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 1);
	cdt_vector_key(tb, sub);
}

static void
fail(const char *what, const char *key, const char *bin)
{
	g_failures++;
	fprintf(stderr, "FAIL %s", key);

	if (bin != NULL) {
		fprintf(stderr, " bin %s", bin);
	}

	fprintf(stderr, ": %s\n", what);
}

static void
check(bool ok, const char *what, const char *key, const char *bin)
{
	g_checks++;

	if (! ok) {
		fail(what, key, bin);
	}
}

static trec *
add_rec(const char *key)
{
	trec *r = &g_recs[g_n_recs++];

	memset(r, 0, sizeof(*r));
	r->key = key;

	return r;
}

static tbin *
add_bin(trec *r, const char *name, bin_class cls, as_bytes_type type)
{
	tbin *b = &r->bins[r->n_bins++];

	b->name = name;
	b->cls = cls;
	b->type = type;

	return b;
}

// A type-16 bin meant to fail rule 'want', or be valid with VECTOR_OK.
static void
add_vector(trec *r, const char *name, vector_result want, uint8_t version,
		uint8_t type, uint32_t dims, uint32_t n, uint64_t bits)
{
	tbin *b = add_bin(r, name, want == VECTOR_OK ? BIN_VALID : BIN_MALFORMED,
			AS_BYTES_VECTOR);

	vec(&b->orig, version, type, dims, n, bits);
	b->rule = want;
	check(vector_check(b->orig.buf, b->orig.sz) == want,
			"the data set's vector fails another rule", r->key, name);
}

static void
add_cdt(trec *r, const char *name, bin_class cls, as_bytes_type type,
		cdt_builder f)
{
	tbin *b = add_bin(r, name, cls, type);

	f(&b->orig, AS_BYTES_VECTOR);
	f(&b->fixed, cls == BIN_CDT ? AS_BYTES_BLOB : AS_BYTES_VECTOR);
}

static void
build(void)
{
	trec *r;
	tbin *b;

	// Valid vectors, one per element type. int32 bit patterns are never
	// non-finite.
	add_vector(add_rec("valid-f16"), "v", VECTOR_OK, 1, FLOAT16, 3, 3, 0x3c00);
	add_vector(add_rec("valid-i32"), "v", VECTOR_OK, 1, INT32, 4, 4,
			0x7f800000);
	add_vector(add_rec("valid-f32"), "v", VECTOR_OK, 1, FLOAT, 2, 2,
			0x3f800000);
	add_vector(add_rec("valid-f64"), "v", VECTOR_OK, 1, DOUBLE, 2, 2,
			0x3ff0000000000000);

	// One malformed vector per rule, in the server's order.
	r = add_rec("short");
	b = add_bin(r, "v", BIN_MALFORMED, AS_BYTES_VECTOR);
	tb_raw(&b->orig, (const uint8_t[]){ 1, FLOAT, 1 }, 3);
	b->rule = VECTOR_SHORT;

	add_vector(add_rec("version"), "v", VECTOR_VERSION, 2, FLOAT, 1, 1,
			0x3f800000);
	add_vector(add_rec("element-type"), "v", VECTOR_ELEMENT_TYPE, 1, 5, 1, 1,
			0);
	add_vector(add_rec("no-dimensions"), "v", VECTOR_NO_DIMENSIONS, 1, FLOAT,
			0, 0, 0);
	add_vector(add_rec("too-many-dimensions"), "v", VECTOR_TOO_MANY_DIMENSIONS,
			1, DOUBLE, 32769, 0, 0);
	add_vector(add_rec("size"), "v", VECTOR_SIZE, 1, FLOAT, 3, 2, 0x3f800000);
	add_vector(add_rec("non-finite-f32"), "v", VECTOR_NON_FINITE, 1, FLOAT, 2,
			2, 0x7fc00000);
	add_vector(add_rec("non-finite-f16"), "v", VECTOR_NON_FINITE, 1, FLOAT16, 2,
			2, 0x7c00);
	add_vector(add_rec("non-finite-f64"), "v", VECTOR_NON_FINITE, 1, DOUBLE, 1,
			1, 0xfff0000000000000);

	// Plain blobs: the bytes of a malformed vector, and a leading 16.
	r = add_rec("blob");
	b = add_bin(r, "b", BIN_CLEAN, AS_BYTES_BLOB);
	vec(&b->orig, 1, FLOAT, 3, 2, 0x3f800000);

	r = add_rec("blob16");
	b = add_bin(r, "b", BIN_CLEAN, AS_BYTES_BLOB);
	tb_raw(&b->orig, (const uint8_t[]){ 0x10, 1, 2, 3 }, 4);

	// Lists and maps holding vector bytes, at several depths.
	add_cdt(add_rec("list-depth-1"), "l", BIN_CDT, AS_BYTES_LIST, cdt_list_d1);
	add_cdt(add_rec("list-depth-2"), "l", BIN_CDT, AS_BYTES_LIST, cdt_list_d2);
	add_cdt(add_rec("list-depth-5"), "l", BIN_CDT, AS_BYTES_LIST, cdt_list_d5);
	add_cdt(add_rec("map-value-depth-1"), "m", BIN_CDT, AS_BYTES_MAP,
			cdt_map_d1);
	add_cdt(add_rec("map-value-depth-3"), "m", BIN_CDT, AS_BYTES_MAP,
			cdt_map_d3);
	add_cdt(add_rec("list-map-multi"), "l", BIN_CDT, AS_BYTES_LIST, cdt_multi);
	add_cdt(add_rec("list-clean"), "l", BIN_CLEAN, AS_BYTES_LIST, cdt_clean);
	add_cdt(add_rec("map-key-vector"), "m", BIN_CDT_KEY, AS_BYTES_MAP,
			cdt_vector_key);
	add_cdt(add_rec("list-map-key-vector"), "l", BIN_CDT_KEY, AS_BYTES_LIST,
			cdt_list_vector_key);

	// One record with all of it: one write fixes v and l, and ok stays.
	r = add_rec("mixed");
	add_vector(r, "v", VECTOR_VERSION, 0, FLOAT, 1, 1, 0x3f800000);
	add_vector(r, "ok", VECTOR_OK, 1, FLOAT, 1, 1, 0x3f800000);
	add_cdt(r, "l", BIN_CDT, AS_BYTES_LIST, cdt_list_d2);
	add_cdt(r, "c", BIN_CLEAN, AS_BYTES_LIST, cdt_clean);
	b = add_bin(r, "i", BIN_INT, AS_BYTES_INTEGER);
	b->ival = 7;

	// A flagged record holding other bin types: only the list is reported.
	r = add_rec("other-bin-types");
	add_cdt(r, "l", BIN_CDT, AS_BYTES_LIST, cdt_list_d1);
	add_bin(r, "h", BIN_HLL, AS_BYTES_HLL);
	b = add_bin(r, "t", BIN_BOOL, AS_BYTES_BOOL);
	b->ival = 1;
	b = add_bin(r, "f", BIN_BOOL, AS_BYTES_BOOL);
	b->ival = 0;
}

static bool
rec_has_type16(const trec *r)
{
	for (uint32_t i = 0; i < r->n_bins; i++) {
		if (r->bins[i].type == AS_BYTES_VECTOR) {
			return true;
		}
	}

	return false;
}

static bool
rec_has_class(const trec *r, bin_class cls)
{
	for (uint32_t i = 0; i < r->n_bins; i++) {
		if (r->bins[i].cls == cls) {
			return true;
		}
	}

	return false;
}

// Whether the server should store the record.
static bool
rec_storable(const trec *r)
{
	return ! (g_no_type16 && rec_has_type16(r)) &&
			! (g_no_bool && rec_has_class(r, BIN_BOOL)) &&
			! (! g_any_map_key && rec_has_class(r, BIN_CDT_KEY));
}

static bool
rec_flagged(const trec *r)
{
	return rec_has_class(r, BIN_MALFORMED) || rec_has_class(r, BIN_CDT) ||
			rec_has_class(r, BIN_CDT_KEY);
}

// Writes the record in one operation, so its generation is 1.
static as_status
put_rec(aerospike *as, const char *ns, const trec *r, as_error *err)
{
	as_key key;
	as_operations ops;
	as_policy_operate policy;

	as_key_init_str(&key, ns, SET, r->key);
	as_policy_operate_init(&policy);
	policy.key = AS_POLICY_KEY_SEND;

	as_error rm_err;

	aerospike_key_remove(as, &rm_err, NULL, &key);

	as_operations_inita(&ops, (uint16_t)r->n_bins);
	ops.ttl = TTL;

	for (uint32_t i = 0; i < r->n_bins; i++) {
		const tbin *b = &r->bins[i];

		switch (b->cls) {
		case BIN_INT:
			as_operations_add_write_int64(&ops, b->name, b->ival);
			break;
		case BIN_BOOL:
			as_operations_add_write_bool(&ops, b->name, b->ival != 0);
			break;
		case BIN_HLL:
			as_operations_hll_init(&ops, b->name, NULL, NULL, 4);
			break;
		default: {
			as_bytes *v = as_bytes_new_wrap(b->orig.buf, b->orig.sz, false);

			as_bytes_set_type(v, b->type);
			as_operations_add_write(&ops, b->name, (as_bin_value *)v);
			break;
		}
		}
	}

	as_record *res = NULL;
	as_status st = aerospike_key_operate(as, err, &policy, &key, &ops, &res);

	as_record_destroy(res);
	as_operations_destroy(&ops);
	as_key_destroy(&key);

	return st;
}

// Reads a record without deserializing lists/maps, so every bin is raw bytes
// with the stored particle type. The record's key is set, as a scan's is.
static as_record *
get_raw(aerospike *as, const char *ns, const char *key_str, as_status *st)
{
	as_key key;
	as_error err;
	as_policy_read policy;
	as_record *rec = NULL;

	as_key_init_str(&key, ns, SET, key_str);
	as_policy_read_init(&policy);
	policy.deserialize = false;

	*st = aerospike_key_get(as, &err, &policy, &key, &rec);
	as_key_destroy(&key);

	if (*st != AEROSPIKE_OK) {
		return NULL;
	}

	as_key_init_str(&rec->key, ns, SET, key_str);

	return rec;
}

static as_bin *
find_bin(as_record *rec, const char *name)
{
	for (uint16_t i = 0; i < rec->bins.size; i++) {
		if (strcmp(rec->bins.entries[i].name, name) == 0) {
			return &rec->bins.entries[i];
		}
	}

	return NULL;
}

static bool
bytes_are(as_bin *bin, as_bytes_type type, const tbuf *want)
{
	if (bin == NULL || bin->valuep == NULL ||
			as_val_type(bin->valuep) != AS_BYTES) {
		return false;
	}

	as_bytes *b = (as_bytes *)bin->valuep;

	return as_bytes_get_type(b) == type && as_bytes_size(b) == want->sz &&
			memcmp(as_bytes_get(b), want->buf, want->sz) == 0;
}

// What the report says of a bin: a "FINDING key bin mode fixable label" line
// for each finding, and a DATA line with the bytes as loaded, base64-encoded.
// The mode is "keys" for the map key finding, which only a run that checks
// map keys reports, and "-" for the others.
static void
print_report_lines(const char *key, const tbin *b)
{
	switch (b->cls) {
	case BIN_MALFORMED:
		printf("FINDING %s %s - 1 Malformed vector: %s\n", key, b->name,
				vector_result_str(b->rule));
		break;
	case BIN_CDT_KEY:
		// The vector fix leaves a vector key alone.
		printf("FINDING %s %s keys 0 Invalid Keys\n", key, b->name);
		printf("FINDING %s %s - 0 List/Map bins with vector bytes\n", key,
				b->name);
		break;
	case BIN_CDT:
		printf("FINDING %s %s - 1 List/Map bins with vector bytes\n", key,
				b->name);
		break;
	default:
		return;
	}

	uint32_t enc_sz = cf_b64_encoded_len(b->orig.sz);
	char *enc = malloc(enc_sz + 1);

	cf_b64_encode(b->orig.buf, b->orig.sz, enc);
	enc[enc_sz] = 0;
	printf("DATA %s %s %s\n", key, b->name, enc);
	free(enc);
}


//==========================================================
// gencheck scenarios.
//

static void
remove_key(aerospike *as, const char *ns, const char *key_str)
{
	as_key key;
	as_error err;

	as_key_init_str(&key, ns, SET, key_str);
	aerospike_key_remove(as, &err, NULL, &key);
	as_key_destroy(&key);
}

static void
put_bins(aerospike *as, const char *ns, const char *key_str, as_record *rec)
{
	as_key key;
	as_error err;

	as_key_init_str(&key, ns, SET, key_str);
	rec->ttl = TTL;

	as_status st = aerospike_key_put(as, &err, NULL, &key, rec);

	as_key_destroy(&key);
	check(st == AEROSPIKE_OK, "put", key_str, NULL);

	if (st != AEROSPIKE_OK) {
		fprintf(stderr, "  %d - %s\n", err.code, err.message);
	}
}

static void
set_raw(as_record *rec, const char *name, const tbuf *tb, as_bytes_type type)
{
	as_record_set_raw_typep(rec, name, tb->buf, tb->sz, type, false);
}

// Replaces a bin of a record read back with a copy of tb, as if the scan had
// read that.
static void
set_raw_copy(as_record *rec, const char *name, const tbuf *tb,
		as_bytes_type type)
{
	uint8_t *copy = malloc(tb->sz);

	memcpy(copy, tb->buf, tb->sz);
	as_record_set_raw_typep(rec, name, copy, tb->sz, type, true);
}

// A copy of tb with a nil after it, as the scan read it padded. Servers
// refuse to store padding now, so it is added in memory.
static void
set_padded(as_record *rec, const char *name, const tbuf *tb,
		as_bytes_type type)
{
	tbuf padded = { 0 };

	tb_raw(&padded, tb->buf, tb->sz);
	tb_u8(&padded, 0xc0);
	set_raw_copy(rec, name, &padded, type);
	tb_free(&padded);
}

static void
reset_bc(backup_config *bc, bool vector_fix, bool cdt_fix)
{
	memset(bc, 0, sizeof(*bc));
	bc->cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;
	bc->check_map_keys = true;
	bc->vector_fix = vector_fix;
	bc->cdt_fix = cdt_fix;
}

// Runs record_check(). With 'rr', leaves the report there; the caller destroys
// it while rec exists.
static void
run_check(aerospike *as, as_record *rec, backup_config *bc, record_report *rr)
{
	uint32_t deepest = 0;
	record_report own = { 0 };

	record_check(as, rec, bc, &deepest, rr != NULL ? rr : &own);
	report_destroy(&own);
}

// Whether the report gives the named bin's finding that fix result, and for a
// failed or skipped fix, that reason.
static bool
fix_is(record_report *rr, const char *bin, finding_label label, fix_result fix,
		const char *reason)
{
	for (uint32_t i = 0; i < rr->n_bins; i++) {
		if (strcmp(rr->bins[i].bin->name, bin) != 0) {
			continue;
		}

		const finding *f = report_find(rr, rr->bins[i].bin, label);

		return f != NULL && f->fix == fix &&
				strcmp(f->reason, reason != NULL ? reason : "") == 0;
	}

	return false;
}

static uint16_t
stored_gen(aerospike *as, const char *ns, const char *key_str)
{
	as_status st;
	as_record *rec = get_raw(as, ns, key_str, &st);
	uint16_t gen = rec != NULL ? rec->gen : 0;

	as_record_destroy(rec);

	return gen;
}

// Puts the record's finding bin: a malformed vector v, or on servers without
// particle type 16, a map m holding vector bytes.
static void
set_finding(as_record *rec, const gc_data *d)
{
	if (g_no_type16) {
		set_raw(rec, "m", &d->m_orig, AS_BYTES_MAP);
	}
	else {
		set_raw(rec, "v", &d->v_size, AS_BYTES_VECTOR);
	}
}

static bool
finding_fixed(as_record *rec, const gc_data *d)
{
	return g_no_type16 ?
			bytes_are(find_bin(rec, "m"), AS_BYTES_MAP, &d->m_fixed) :
			bytes_are(find_bin(rec, "v"), AS_BYTES_BLOB, &d->v_size);
}

static uint64_t
fixed_count(const backup_config *bc)
{
	return bc->vector.fixed + bc->vector.cdt_fixed;
}

static uint64_t
failed_count(const backup_config *bc)
{
	return bc->vector.fix_failed + bc->vector.cdt_fix_failed;
}

// Updated after it was read: nothing is written, and the fix counts as failed.
// Read again, the fix goes through and the read matches the write.
static void
gc_updated(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-updated";
	uint32_t n_vec = g_no_type16 ? 0 : 1;
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 2);

	if (! g_no_type16) {
		set_raw(&rec, "v", &d->v_size, AS_BYTES_VECTOR);
	}

	set_raw(&rec, "l", &d->l_orig, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);

	as_record *stale = get_raw(as, ns, k, &st);

	if (! g_no_type16) {
		set_raw(&rec, "v", &d->v_non_finite, AS_BYTES_VECTOR);
	}

	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	record_report rr = { 0 };
	const char *changed = "record changed since it was read";

	reset_bc(&bc, true, false);
	run_check(as, stale, &bc, &rr);
	check(fixed_count(&bc) == 0 && bc.vector.fix_failed == n_vec &&
			bc.vector.cdt_fix_failed == 1, "a stale read was fixed", k, NULL);
	check((g_no_type16 || fix_is(&rr, "v", LABEL_MALFORMED_VECTOR, FIX_FAILED,
			changed)) && fix_is(&rr, "l", LABEL_CDT_VECTOR, FIX_FAILED, changed),
			"the report doesn't say the record changed", k, NULL);
	report_destroy(&rr);
	check((g_no_type16 ||
			bytes_are(find_bin(stale, "v"), AS_BYTES_VECTOR, &d->v_size)) &&
			bytes_are(find_bin(stale, "l"), AS_BYTES_LIST, &d->l_orig),
			"the stale read was changed", k, NULL);

	as_record *cur = get_raw(as, ns, k, &st);

	check(cur != NULL && cur->gen == 2 && (g_no_type16 ||
			bytes_are(find_bin(cur, "v"), AS_BYTES_VECTOR, &d->v_non_finite)) &&
			bytes_are(find_bin(cur, "l"), AS_BYTES_LIST, &d->l_orig),
			"overwrote the update", k, NULL);

	reset_bc(&bc, true, false);
	run_check(as, cur, &bc, &rr);
	check(bc.vector.fixed == n_vec && bc.vector.cdt_fixed == 1 &&
			failed_count(&bc) == 0, "not fixed", k, NULL);
	check((g_no_type16 || fix_is(&rr, "v", LABEL_MALFORMED_VECTOR, FIX_FIXED,
			NULL)) && fix_is(&rr, "l", LABEL_CDT_VECTOR, FIX_FIXED, NULL),
			"the report doesn't say fixed", k, NULL);
	report_destroy(&rr);
	check(cur->gen == 3 && (g_no_type16 ||
			bytes_are(find_bin(cur, "v"), AS_BYTES_BLOB, &d->v_non_finite)) &&
			bytes_are(find_bin(cur, "l"), AS_BYTES_LIST, &d->l_fixed),
			"the read doesn't match the write", k, NULL);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 3 && (g_no_type16 ||
			bytes_are(find_bin(after, "v"), AS_BYTES_BLOB, &d->v_non_finite)) &&
			bytes_are(find_bin(after, "l"), AS_BYTES_LIST, &d->l_fixed),
			"the server doesn't hold the fix", k, NULL);

	as_record_destroy(stale);
	as_record_destroy(cur);
	as_record_destroy(after);
}

// Deleted after it was read: not recreated.
static void
gc_deleted(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-deleted";
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 1);
	set_raw(&rec, "l", &d->l_orig, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *gone = get_raw(as, ns, k, &st);

	remove_key(as, ns, k);
	record_report rr = { 0 };

	reset_bc(&bc, true, false);
	run_check(as, gone, &bc, &rr);
	check(bc.vector.cdt_fix_failed == 1, "counted as fixed", k, NULL);
	check(fix_is(&rr, "l", LABEL_CDT_VECTOR, FIX_FAILED,
			"record changed since it was read"),
			"the report doesn't say the record changed", k, NULL);
	report_destroy(&rr);
	as_record_destroy(gone);

	gone = get_raw(as, ns, k, &st);
	check(gone == NULL && st == AEROSPIKE_ERR_RECORD_NOT_FOUND, "recreated", k,
			NULL);
	as_record_destroy(gone);
}

// A vector in an ordered list isn't patched, but the record's other bins are
// still fixed. A valid vector bin is left alone.
static void
gc_ordered(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-ordered";
	uint32_t n_vec = g_no_type16 ? 0 : 1;
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 3);
	set_raw(&rec, "o", &d->ordered, AS_BYTES_LIST);

	if (! g_no_type16) {
		set_raw(&rec, "v", &d->v_size, AS_BYTES_VECTOR);
		set_raw(&rec, "ok", &d->ok, AS_BYTES_VECTOR);
	}

	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *ord = get_raw(as, ns, k, &st);

	reset_bc(&bc, true, false);
	run_check(as, ord, &bc, NULL);
	check(bc.vector.cdt_fix_failed == 1 && bc.vector.cdt_fixed == 0 &&
			bc.vector.fixed == n_vec && bc.vector.fix_failed == 0, "counters",
			k, NULL);
	as_record_destroy(ord);

	ord = get_raw(as, ns, k, &st);
	check(ord != NULL && ord->gen == 1 + n_vec &&
			bytes_are(find_bin(ord, "o"), AS_BYTES_LIST, &d->ordered) &&
			(g_no_type16 ||
					(bytes_are(find_bin(ord, "v"), AS_BYTES_BLOB, &d->v_size) &&
					bytes_are(find_bin(ord, "ok"), AS_BYTES_VECTOR, &d->ok))),
			"wrong bins written", k, NULL);
	as_record_destroy(ord);
}

// A valid vector only: no write.
static void
gc_valid(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-valid";
	backup_config bc;
	as_record rec;
	as_status st;

	if (g_no_type16) {
		return;
	}

	remove_key(as, ns, k);
	as_record_inita(&rec, 1);
	set_raw(&rec, "ok", &d->ok, AS_BYTES_VECTOR);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *valid = get_raw(as, ns, k, &st);

	reset_bc(&bc, true, false);
	run_check(as, valid, &bc, NULL);
	check(bc.vector.bins == 1 && bc.vector.results[VECTOR_OK] == 1 &&
			fixed_count(&bc) + failed_count(&bc) == 0, "counters", k, NULL);
	as_record_destroy(valid);
	check(stored_gen(as, ns, k) == 1, "written", k, NULL);
}

// A record with a vector finding and a list that needs the padding fix, read
// back padded.
static as_record *
read_padded(aerospike *as, const char *ns, const char *k, const gc_data *d,
		const tbuf *list)
{
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 2);
	set_finding(&rec, d);
	set_raw(&rec, "c", list, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_padded(read, "c", list, AS_BYTES_LIST);

	return read;
}

// The padding fix writes its own bin only, so without --vector-fix it still
// runs on a list that holds no vector bytes, beside a vector finding.
static void
gc_padding_fix_beside(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-padding-fix-beside";
	backup_config bc;
	as_status st;
	as_record *read = read_padded(as, ns, k, d, &d->clean);

	record_report rr = { 0 };

	reset_bc(&bc, false, true);
	run_check(as, read, &bc, &rr);
	check(bc.cdt_fix_skipped_vector == 0 && bc.cdt_list.fixed == 1,
			"the padding fix didn't run", k, NULL);
	check(fix_is(&rr, "c", LABEL_PADDING, FIX_FIXED, NULL),
			"the report doesn't say the list was fixed", k, NULL);
	report_destroy(&rr);
	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 2 &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST, &d->clean) &&
			! finding_fixed(after, d),
			"the padding fix wasn't stored, or wrote the vector finding", k, NULL);
	as_record_destroy(after);
}

// With --vector-fix, the padding fix runs after the vector fix, and keeps it.
static void
gc_list_fix_after(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-list-fix-after";
	backup_config bc;
	as_status st;
	as_record *read = read_padded(as, ns, k, d, &d->clean);

	record_report rr = { 0 };

	reset_bc(&bc, true, true);
	run_check(as, read, &bc, &rr);
	check(fixed_count(&bc) == 1 && failed_count(&bc) == 0 &&
			bc.cdt_list.fixed == 1 && bc.cdt_fix_skipped_vector == 0,
			"counters", k, NULL);
	check(fix_is(&rr, "c", LABEL_PADDING, FIX_FIXED, NULL),
			"the report doesn't say the list was fixed", k, NULL);
	report_destroy(&rr);
	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 3 && finding_fixed(after, d) &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST, &d->clean),
			"the list fix undid the vector fix, or didn't run", k, NULL);
	as_record_destroy(after);
}

// A padded list holding vector bytes: the vector fix writes only the value,
// which also drops the padding, so the list fix has nothing left to do.
static void
gc_padded_vector_list(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-padded-vector-list";
	backup_config bc;
	as_status st;
	as_record *read = read_padded(as, ns, k, d, &d->l_orig);

	record_report rr = { 0 };

	reset_bc(&bc, true, true);
	run_check(as, read, &bc, &rr);
	check(fixed_count(&bc) == 2 && failed_count(&bc) == 0 &&
			bc.cdt_list.fixed == 1, "counters", k, NULL);
	check(fix_is(&rr, "c", LABEL_CDT_VECTOR, FIX_FIXED, NULL) &&
			fix_is(&rr, "c", LABEL_PADDING, FIX_FIXED, NULL),
			"the report doesn't say the list was fixed", k, NULL);
	report_destroy(&rr);
	check(bytes_are(find_bin(read, "c"), AS_BYTES_LIST, &d->l_fixed),
			"the read doesn't match the write", k, NULL);
	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 2 && finding_fixed(after, d) &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST, &d->l_fixed),
			"not fixed in one write", k, NULL);
	as_record_destroy(after);
}

// A map the server refuses, beside a malformed vector and a list holding
// vector bytes: the vector and the list are still fixed. 'bad' replaces the
// map in memory. Servers 7.1 and later refuse both maps used here. When the
// walk predicts the refusal, the second round writes the vector and the list
// together, generation 2. Otherwise the last round writes the vector alone,
// then the list is written on its own, generation 3.
static void
gc_refused(aerospike *as, const char *ns, const gc_data *d, const char *k,
		const tbuf *bad, uint16_t want_gen)
{
	backup_config bc;
	as_record rec;
	as_status st;

	if (g_no_type16 || g_any_map_key) {
		return;
	}

	remove_key(as, ns, k);
	as_record_inita(&rec, 3);
	set_raw(&rec, "v", &d->v_size, AS_BYTES_VECTOR);
	set_raw(&rec, "m", &d->m_orig, AS_BYTES_MAP);
	set_raw(&rec, "l", &d->l_orig, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_raw_copy(read, "m", bad, AS_BYTES_MAP);
	reset_bc(&bc, true, false);
	run_check(as, read, &bc, NULL);
	check(bc.vector.fixed == 1 && bc.vector.cdt_fix_failed == 1 &&
			bc.vector.cdt_fixed == 1, "counters", k, NULL);
	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == want_gen &&
			bytes_are(find_bin(after, "v"), AS_BYTES_BLOB, &d->v_size) &&
			bytes_are(find_bin(after, "m"), AS_BYTES_MAP, &d->m_orig) &&
			bytes_are(find_bin(after, "l"), AS_BYTES_LIST, &d->l_fixed),
			"wrong bins written", k, NULL);
	as_record_destroy(after);
}

// A list/map the fix can't change: nothing is written, and it counts as
// failed. 'bad' replaces the bin in memory.
static void
gc_unfixable(aerospike *as, const char *ns, const gc_data *d, const char *k,
		const tbuf *bad, as_bytes_type type, uint64_t want_over)
{
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 1);
	set_raw(&rec, "l", &d->clean, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_raw_copy(read, "l", bad, type);
	reset_bc(&bc, true, false);
	run_check(as, read, &bc, NULL);
	check(bc.vector.cdt_bins == 1 && bc.vector.cdt_fix_failed == 1 &&
			bc.vector.cdt_fixed == 0 && bc.cdt_depth_over == want_over,
			"counters", k, NULL);
	as_record_destroy(read);
	check(stored_gen(as, ns, k) == 1, "written", k, NULL);
}

// Stores 'first' as bin f, when given, and the ordered list [1, 2] as bin s,
// then reads the record back with s replaced by 'scanned'.
static as_record *
read_order(aerospike *as, const char *ns, const char *k, const gc_data *d,
		const char *first, const tbuf *first_tb, as_bytes_type first_type,
		const tbuf *scanned)
{
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 2);

	if (first != NULL) {
		set_raw(&rec, first, first_tb, first_type);
	}

	set_raw(&rec, "s", &d->sorted, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_raw_copy(read, "s", scanned, AS_BYTES_LIST);

	return read;
}

// Whether a record still has the TTL it was written with. The client works it out
// from its own clock, so it reads high if the server's clock is ahead.
static bool
ttl_kept(uint32_t ttl)
{
	return ttl <= TTL + 60 && ttl > TTL - 3600;
}

// Checks bin s on the server, and the record's generation.
static void
check_order_stored(aerospike *as, const char *ns, const char *k,
		const tbuf *want, uint16_t want_gen, const char *what)
{
	as_status st;
	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == want_gen &&
			bytes_are(find_bin(after, "s"), AS_BYTES_LIST, want), what, k, NULL);
	check(after != NULL && ttl_kept(after->ttl), "TTL not kept", k, NULL);
	as_record_destroy(after);
}

// The order fix writes its own bin only, so without --vector-fix it still
// runs on a list that holds no vector bytes, beside a vector finding.
static void
gc_order_fix(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-order-fix";
	backup_config bc;
	as_record *read = g_no_type16 ?
			read_order(as, ns, k, d, "m", &d->m_orig, AS_BYTES_MAP, &d->swapped) :
			read_order(as, ns, k, d, "v", &d->v_size, AS_BYTES_VECTOR,
					&d->swapped);

	reset_bc(&bc, false, true);
	run_check(as, read, &bc, NULL);
	check(bc.cdt_list.fixed == 1 && bc.cdt_fix_skipped_vector == 0,
			"the order fix didn't run", k, NULL);
	as_record_destroy(read);
	check_order_stored(as, ns, k, &d->sorted, 2, "the order fix wasn't stored");
}

// With --vector-fix, the order fix runs after a vector fix that had nothing it
// could write, since the record is as it was read.
static void
gc_order_fix_unfixable(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-order-fix-unfixable";
	backup_config bc;
	as_record *read = read_order(as, ns, k, d, "o", &d->ordered,
			AS_BYTES_LIST, &d->swapped);

	reset_bc(&bc, true, true);
	run_check(as, read, &bc, NULL);
	check(bc.vector.cdt_fix_failed == 1 && bc.cdt_list.fixed == 1 &&
			bc.cdt_fix_skipped_vector == 0, "the order fix didn't run", k, NULL);
	as_record_destroy(read);
	check_order_stored(as, ns, k, &d->sorted, 2, "the order fix wasn't stored");
}

// The list fix of a record updated or deleted since it was read: nothing is
// written, so the update stays, and a deleted record stays deleted. 'padding'
// tests the padding fix, and otherwise the order fix.
static void
gc_list_fix_stale(aerospike *as, const char *ns, const gc_data *d, bool padding,
		bool deleted)
{
	const char *k = "gc-list-fix-stale";
	const char *what = padding ?
			(deleted ? "padding fix, deleted" : "padding fix, updated") :
			(deleted ? "order fix, deleted" : "order fix, updated");
	backup_config bc;
	as_status st;
	as_record *read = read_order(as, ns, k, d, NULL, NULL, AS_BYTES_UNDEF,
			&d->swapped);

	if (padding) {
		set_padded(read, "s", &d->sorted, AS_BYTES_LIST);
	}

	if (deleted) {
		remove_key(as, ns, k);
	}
	else {
		as_record rec;

		as_record_inita(&rec, 2);
		set_raw(&rec, "s", &d->sorted_other, AS_BYTES_LIST);
		as_record_set_int64(&rec, "n", 42);
		put_bins(as, ns, k, &rec);
		as_record_destroy(&rec);
	}

	record_report rr = { 0 };

	reset_bc(&bc, false, true);
	run_check(as, read, &bc, &rr);
	check(bc.cdt_list.fixed == 0 && bc.cdt_list.nf_failed == 1, "counters",
			what, NULL);
	check(fix_is(&rr, "s", padding ? LABEL_PADDING : LABEL_ORDER, FIX_FAILED,
			"record changed since it was read"),
			"the report doesn't say the record changed", what, NULL);
	report_destroy(&rr);
	as_record_destroy(read);

	if (! deleted) {
		check_order_stored(as, ns, k, &d->sorted_other, 2, "overwrote the update");
		return;
	}

	as_record *after = get_raw(as, ns, k, &st);

	check(after == NULL && st == AEROSPIKE_ERR_RECORD_NOT_FOUND,
			"the fix brought the record back", what, NULL);
	as_record_destroy(after);
}

// Two list bins to fix in one record: each write checks the generation the one
// before it left. A bin added since the read, which the fix doesn't know of,
// would change the generation, so here nothing else writes.
static void
gc_two_list_fixes(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-two-list-fixes";
	backup_config bc;
	as_status st;
	as_record *read = read_order(as, ns, k, d, "c", &d->clean, AS_BYTES_LIST,
			&d->swapped);

	set_padded(read, "c", &d->clean, AS_BYTES_LIST);
	reset_bc(&bc, false, true);
	run_check(as, read, &bc, NULL);
	check(bc.cdt_list.fixed == 2 && bc.cdt_list.nf_failed == 0, "counters", k,
			NULL);
	as_record_destroy(read);
	check_order_stored(as, ns, k, &d->sorted, 3, "the order fix wasn't stored");

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST, &d->clean),
			"the padding fix wasn't stored", k, NULL);
	as_record_destroy(after);
}

// After the vector fix finds the record updated since it was read, the order
// fix doesn't run either: it would fail the same way.
static void
gc_order_fix_updated(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-order-fix-updated";
	backup_config bc;
	as_record *read = g_no_type16 ?
			read_order(as, ns, k, d, "m", &d->m_orig, AS_BYTES_MAP, &d->swapped) :
			read_order(as, ns, k, d, "v", &d->v_size, AS_BYTES_VECTOR,
					&d->swapped);
	as_record rec;

	as_record_inita(&rec, 1);
	set_raw(&rec, "s", &d->sorted_other, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	reset_bc(&bc, true, true);
	run_check(as, read, &bc, NULL);
	check(bc.cdt_list.fixed == 0 && bc.cdt_fix_skipped_vector == 1,
			"the order fix wasn't skipped", k, NULL);
	as_record_destroy(read);
	check_order_stored(as, ns, k, &d->sorted_other, 2, "overwrote the update");
}

// Without --vector-fix, the order fix of a list holding vector bytes is
// skipped: the write would carry them.
static void
gc_order_fix_vector(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-order-fix-vector";
	backup_config bc;
	as_record *read = read_order(as, ns, k, d, NULL, NULL, AS_BYTES_UNDEF,
			&d->swapped_vec);

	reset_bc(&bc, false, true);
	run_check(as, read, &bc, NULL);
	check(bc.cdt_list.fixed == 0 && bc.cdt_fix_skipped_vector == 1,
			"the order fix wasn't skipped", k, NULL);
	as_record_destroy(read);
	check_order_stored(as, ns, k, &d->sorted, 1, "written");
}

// A padded list without vector bytes, in a record without vector findings:
// the padding fix runs, with or without --vector-fix.
static void
gc_list_fix_clean(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-list-fix-clean";
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 1);
	set_raw(&rec, "c", &d->clean, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_padded(read, "c", &d->clean, AS_BYTES_LIST);
	reset_bc(&bc, false, true);
	run_check(as, read, &bc, NULL);
	check(bc.cdt_list.fixed == 1 && bc.cdt_fix_skipped_vector == 0,
			"the padding fix didn't run", k, NULL);
	check(bytes_are(find_bin(read, "c"), AS_BYTES_LIST, &d->clean),
			"the read doesn't match the write", k, NULL);
	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 2 &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST, &d->clean),
			"the padding fix wasn't stored", k, NULL);
	as_record_destroy(after);
}

// A list nested too deep doesn't hold back the fixes of the record's other
// bins, which write those bins alone. With vector bytes, a padded list and
// map the vector fix wrote count as fixed, since the write dropped the
// padding. Without, the padding fix writes the list.
static void
gc_padded_deep(aerospike *as, const char *ns, const gc_data *d, bool vectors)
{
	const char *k = vectors ? "gc-padded-deep" : "gc-padded-deep-clean";
	const tbuf *list = vectors ? &d->l_orig : &d->clean;
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 3);
	set_raw(&rec, "c", list, AS_BYTES_LIST);
	set_raw(&rec, "d", &d->clean, AS_BYTES_LIST);

	if (vectors) {
		set_raw(&rec, "m", &d->m_orig, AS_BYTES_MAP);
	}

	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);
	tbuf tb = { 0 };

	set_padded(read, "c", list, AS_BYTES_LIST);

	if (vectors) {
		set_padded(read, "m", &d->m_orig, AS_BYTES_MAP);
	}

	for (uint32_t i = 0; i < 66; i++) {
		mp_list(&tb, 1);
	}

	mp_int(&tb, 1);
	set_raw_copy(read, "d", &tb, AS_BYTES_LIST);
	tb_free(&tb);

	reset_bc(&bc, true, true);
	run_check(as, read, &bc, NULL);

	if (vectors) {
		check(bc.vector.cdt_fixed == 2 && bc.cdt_list.fixed == 1 &&
				bc.cdt_map.fixed == 1 && bc.cdt_fix_skipped_depth == 0 &&
				bc.cdt_depth_over == 1, "counters", k, NULL);
	}
	else {
		check(bc.vector.cdt_bins == 0 && bc.cdt_list.fixed == 1 &&
				bc.cdt_fix_skipped_depth == 0 && bc.cdt_depth_over == 1,
				"counters", k, NULL);
	}

	as_record_destroy(read);

	as_record *after = get_raw(as, ns, k, &st);

	check(after != NULL && after->gen == 2 &&
			bytes_are(find_bin(after, "c"), AS_BYTES_LIST,
					vectors ? &d->l_fixed : &d->clean) &&
			bytes_are(find_bin(after, "d"), AS_BYTES_LIST, &d->clean) &&
			(! vectors ||
					bytes_are(find_bin(after, "m"), AS_BYTES_MAP, &d->m_fixed)),
			"wrong bins written", k, NULL);
	as_record_destroy(after);
}

// --vector-check-only runs only the walk: a padded list without vector bytes
// is neither flagged nor fixed, even with the list fix set.
static void
gc_vector_only(aerospike *as, const char *ns, const gc_data *d)
{
	const char *k = "gc-vector-only";
	backup_config bc;
	as_record rec;
	as_status st;

	remove_key(as, ns, k);
	as_record_inita(&rec, 1);
	set_raw(&rec, "c", &d->clean, AS_BYTES_LIST);
	put_bins(as, ns, k, &rec);
	as_record_destroy(&rec);

	as_record *read = get_raw(as, ns, k, &st);

	set_padded(read, "c", &d->clean, AS_BYTES_LIST);

	uint32_t deepest = 0;

	reset_bc(&bc, true, true);
	bc.vector_only = true;
	bc.check_map_keys = false;
	record_report rr = { 0 };

	check(! record_check(as, read, &bc, &deepest, &rr) && deepest == 1 &&
			bc.cdt_list.fixed == 0 && bc.cdt_fix_skipped_vector == 0,
			"the list was checked", k, NULL);
	report_destroy(&rr);
	as_record_destroy(read);
	check(stored_gen(as, ns, k) == 1, "written", k, NULL);
}

static void
gc_data_build(gc_data *d)
{
	memset(d, 0, sizeof(*d));
	vec(&d->v_size, 1, FLOAT, 3, 2, 0x3f800000);
	vec(&d->v_non_finite, 1, FLOAT, 1, 1, 0x7f800000);
	vec(&d->ok, 1, FLOAT, 1, 1, 0x3f800000);
	cdt_list_d1(&d->l_orig, AS_BYTES_VECTOR);
	cdt_list_d1(&d->l_fixed, AS_BYTES_BLOB);
	cdt_map_d1(&d->m_orig, AS_BYTES_VECTOR);
	cdt_map_d1(&d->m_fixed, AS_BYTES_BLOB);
	mp_list(&d->clean, 2);
	mp_int(&d->clean, 1);
	mp_int(&d->clean, 2);
	mp_list(&d->ordered, 2);
	tb_raw(&d->ordered, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
	mp_vec(&d->ordered, AS_BYTES_VECTOR, 1);
	tb_raw(&d->sorted, (const uint8_t[]){ 0x93, 0xc7, 0x00, 0x01, 0x01, 0x02 },
			6);
	tb_raw(&d->sorted_other,
			(const uint8_t[]){ 0x93, 0xc7, 0x00, 0x01, 0x03, 0x04 }, 6);
	tb_raw(&d->swapped, (const uint8_t[]){ 0x93, 0xc7, 0x00, 0x01, 0x02, 0x01 },
			6);
	mp_list(&d->swapped_vec, 3);
	tb_raw(&d->swapped_vec, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
	mp_vec(&d->swapped_vec, AS_BYTES_VECTOR, 1);
	mp_int(&d->swapped_vec, 1);
}

static void
gc_data_free(gc_data *d)
{
	tbuf *all[] = { &d->v_size, &d->v_non_finite, &d->ok, &d->l_orig,
			&d->l_fixed, &d->m_orig, &d->m_fixed, &d->clean, &d->ordered,
			&d->sorted, &d->sorted_other, &d->swapped, &d->swapped_vec };

	for (size_t i = 0; i < sizeof(all) / sizeof(all[0]); i++) {
		tb_free(all[i]);
	}
}


//==========================================================
// Modes.
//

static int
load(aerospike *as, const char *ns)
{
	uint32_t n_bins = 0;
	uint32_t n_valid = 0;
	uint32_t n_cdt = 0;
	uint32_t n_flagged = 0;
	uint32_t n_unfixable = 0;
	uint32_t n_unfixable_recs = 0;
	uint32_t n_stored = 0;
	uint32_t n_refused = 0;
	uint32_t n_rule[VECTOR_N_RESULTS] = { 0 };

	for (uint32_t i = 0; i < g_n_recs; i++) {
		const trec *r = &g_recs[i];
		bool want_stored = rec_storable(r);
		as_error err;
		as_status st = put_rec(as, ns, r, &err);

		if (st != AEROSPIKE_OK) {
			n_refused++;
			check(! want_stored, "refused", r->key, NULL);

			if (want_stored) {
				fprintf(stderr, "  %d - %s\n", err.code, err.message);
			}

			continue;
		}

		n_stored++;
		check(want_stored, "stored, but the server should refuse it", r->key,
				NULL);

		bool flagged = rec_flagged(r);

		for (uint32_t j = 0; j < r->n_bins; j++) {
			const tbin *b = &r->bins[j];

			if (b->type == AS_BYTES_VECTOR) {
				n_bins++;
				n_valid += b->cls == BIN_VALID ? 1 : 0;
				n_rule[b->rule]++;
			}

			n_cdt += b->cls == BIN_CDT || b->cls == BIN_CDT_KEY ? 1 : 0;
			n_unfixable += b->cls == BIN_CDT_KEY ? 1 : 0;

			if (! flagged) {
				continue;
			}

			print_report_lines(r->key, b);
		}

		if (flagged) {
			n_flagged++;
			printf("FLAGGED %s\n", r->key);
		}

		if (rec_has_class(r, BIN_CDT_KEY)) {
			n_unfixable_recs++;
		}
	}

	printf("load: %u stored, %u refused\n", n_stored, n_refused);
	printf("EXPECT %u %u %u %u %u %u %u\n", n_bins, n_valid, n_bins - n_valid,
			n_cdt, n_flagged, n_unfixable, n_unfixable_recs);

	// The partition of the list bin with a vector map key, so a run can
	// check it alone.
	if (g_any_map_key) {
		as_key key;

		as_key_init_str(&key, ns, SET, "list-map-key-vector");
		printf("LIST_KEY_PARTITION %u\n",
				as_partition_getid(as_key_digest(&key)->value, 4096));
		as_key_destroy(&key);
	}
	printf("RULES");

	for (int res = VECTOR_OK + 1; res < VECTOR_N_RESULTS; res++) {
		printf(" %u", n_rule[res]);
	}

	printf("\n");

	return g_failures == 0 ? 0 : 1;
}

static int
verify(aerospike *as, const char *ns, bool fixed)
{
	for (uint32_t i = 0; i < g_n_recs; i++) {
		trec *r = &g_recs[i];

		if (! rec_storable(r)) {
			continue;
		}

		as_status st;
		as_record *rec = get_raw(as, ns, r->key, &st);

		check(rec != NULL, "not found", r->key, NULL);

		if (rec == NULL) {
			continue;
		}

		// The vector fix is one write, and only to records it fixes.
		uint16_t gen = fixed && (rec_has_class(r, BIN_MALFORMED) ||
				rec_has_class(r, BIN_CDT)) ? 2 : 1;

		g_checks++;

		if (rec->gen != gen) {
			g_failures++;
			fprintf(stderr, "FAIL %s: generation %u, expected %u\n", r->key,
					rec->gen, gen);
		}

		check(ttl_kept(rec->ttl), "TTL not kept", r->key, NULL);
		check(rec->bins.size == r->n_bins, "bin count", r->key, NULL);

		for (uint32_t j = 0; j < r->n_bins; j++) {
			tbin *b = &r->bins[j];
			as_bin *got = find_bin(rec, b->name);

			switch (b->cls) {
			case BIN_INT:
				check(got != NULL && as_val_type(got->valuep) == AS_INTEGER &&
						((as_integer *)got->valuep)->value == b->ival,
						"integer changed", r->key, b->name);
				break;
			case BIN_BOOL:
				check(got != NULL && as_val_type(got->valuep) == AS_BOOLEAN &&
						((as_boolean *)got->valuep)->value == (b->ival != 0),
						"boolean changed", r->key, b->name);
				break;
			case BIN_HLL:
				check(got != NULL && as_val_type(got->valuep) == AS_BYTES &&
						as_bytes_get_type((as_bytes *)got->valuep) ==
								AS_BYTES_HLL, "not a HyperLogLog", r->key,
						b->name);
				break;
			case BIN_CLEAN:
			case BIN_VALID:
			case BIN_CDT_KEY:
				check(bytes_are(got, b->type, &b->orig), "changed", r->key,
						b->name);
				break;
			case BIN_MALFORMED:
				check(bytes_are(got, fixed ? AS_BYTES_BLOB : AS_BYTES_VECTOR,
						&b->orig), fixed ? "not a blob with the same bytes" :
								"changed", r->key, b->name);
				break;
			case BIN_CDT:
				check(bytes_are(got, b->type, fixed ? &b->fixed : &b->orig),
						fixed ? "vector subtypes not patched to blob" :
								"changed", r->key, b->name);
				break;
			}
		}

		as_record_destroy(rec);
	}

	printf("verify %s: %u checks, %u failures\n", fixed ? "fixed" : "unfixed",
			g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}

static int
gencheck(aerospike *as, const char *ns)
{
	gc_data d;
	tbuf bad = { 0 };

	gc_data_build(&d);

	gc_updated(as, ns, &d);
	gc_deleted(as, ns, &d);
	gc_ordered(as, ns, &d);
	gc_valid(as, ns, &d);
	gc_padding_fix_beside(as, ns, &d);
	gc_list_fix_after(as, ns, &d);
	gc_padded_vector_list(as, ns, &d);
	gc_order_fix(as, ns, &d);
	gc_order_fix_unfixable(as, ns, &d);
	gc_order_fix_updated(as, ns, &d);
	gc_list_fix_stale(as, ns, &d, false, false);
	gc_list_fix_stale(as, ns, &d, false, true);
	gc_list_fix_stale(as, ns, &d, true, false);
	gc_list_fix_stale(as, ns, &d, true, true);
	gc_two_list_fixes(as, ns, &d);
	gc_order_fix_vector(as, ns, &d);
	gc_list_fix_clean(as, ns, &d);
	gc_padded_deep(as, ns, &d, true);
	gc_padded_deep(as, ns, &d, false);
	gc_vector_only(as, ns, &d);

	// An invalid key type, which the walk predicts, so the second round
	// leaves the map out.
	mp_map(&bad, 1);
	tb_u8(&bad, 0xcb);
	tb_be(&bad, 0x3ff8000000000000, 8); // 1.5
	mp_vec(&bad, AS_BYTES_VECTOR, 1);
	gc_refused(as, ns, &d, "gc-refused-key", &bad, 2);

	// Duplicate keys in a nested map, which nothing predicts, so the last
	// round writes the type-16 bin alone, then the list is written on its
	// own.
	bad.sz = 0;
	mp_map(&bad, 2);
	mp_str(&bad, "a");
	mp_map(&bad, 2);
	mp_int(&bad, 1);
	mp_int(&bad, 1);
	mp_int(&bad, 1);
	mp_int(&bad, 2);
	mp_str(&bad, "b");
	mp_vec(&bad, AS_BYTES_VECTOR, 1);
	gc_refused(as, ns, &d, "gc-refused-nested", &bad, 3);

	// A vector key.
	bad.sz = 0;
	cdt_vector_key(&bad, AS_BYTES_VECTOR);
	gc_unfixable(as, ns, &d, "gc-vector-key", &bad, AS_BYTES_MAP, 0);

	// A vector, then a chain past the depth limit.
	bad.sz = 0;
	mp_list(&bad, 2);
	mp_vec(&bad, AS_BYTES_VECTOR, 1);

	for (uint32_t i = 0; i < 65; i++) {
		mp_list(&bad, 1);
	}

	mp_int(&bad, 1);
	gc_unfixable(as, ns, &d, "gc-too-deep", &bad, AS_BYTES_LIST, 1);

	tb_free(&bad);

	static const char *done[] = { "gc-updated", "gc-ordered", "gc-valid",
			"gc-padding-fix-beside", "gc-list-fix-after", "gc-padded-vector-list",
			"gc-order-fix", "gc-order-fix-unfixable", "gc-order-fix-updated",
			"gc-order-fix-vector", "gc-list-fix-stale", "gc-two-list-fixes",
			"gc-list-fix-clean", "gc-padded-deep",
			"gc-padded-deep-clean", "gc-vector-only",
			"gc-refused-key", "gc-refused-nested", "gc-vector-key",
			"gc-too-deep" };

	for (size_t i = 0; i < sizeof(done) / sizeof(done[0]); i++) {
		remove_key(as, ns, done[i]);
	}

	// What vector.sh's next run finds: one vector in an ordered list.
	as_record rec;

	remove_key(as, ns, "gc-left");
	as_record_inita(&rec, 1);
	set_raw(&rec, "o", &d.ordered, AS_BYTES_LIST);
	put_bins(as, ns, "gc-left", &rec);
	as_record_destroy(&rec);

	gc_data_free(&d);
	printf("gencheck: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}

static int
bulk(aerospike *as, const char *ns, uint32_t n_records)
{
	static uint8_t blob[60000];
	tbuf list = { 0 };

	memset(blob, 0x5a, sizeof(blob));
	mp_list(&list, 2);
	mp_vec(&list, AS_BYTES_VECTOR, 1);
	mp_raw(&list, AS_BYTES_BLOB, blob, sizeof(blob));

	for (uint32_t i = 0; i < n_records; i++) {
		char key_str[32];
		as_key key;
		as_record rec;
		as_error err;

		snprintf(key_str, sizeof(key_str), "bulk-%u", i);
		as_key_init_str(&key, ns, "vec-bulk", key_str);
		as_record_inita(&rec, 1);
		as_record_set_raw_typep(&rec, "l", list.buf, list.sz, AS_BYTES_LIST,
				false);

		as_status st = aerospike_key_put(as, &err, NULL, &key, &rec);

		as_record_destroy(&rec);
		as_key_destroy(&key);
		check(st == AEROSPIKE_OK, "put", key_str, NULL);
	}

	tb_free(&list);
	printf("bulk: %u records, %u failures\n", n_records, g_failures);

	return g_failures == 0 ? 0 : 1;
}

// Nested past 64 levels only through an empty list, which servers before
// 8.2.1 still store.
static int
deep(aerospike *as, const char *ns)
{
	tbuf list = { 0 };
	as_key key;
	as_record rec;
	as_error err;

	for (uint32_t i = 0; i < 64; i++) {
		mp_list(&list, 1);
	}

	mp_list(&list, 0);
	as_key_init_str(&key, ns, "vec-deep", "deep-empty");
	as_record_inita(&rec, 1);
	as_record_set_raw_typep(&rec, "l", list.buf, list.sz, AS_BYTES_LIST, false);

	as_status st = aerospike_key_put(as, &err, NULL, &key, &rec);

	as_record_destroy(&rec);
	as_key_destroy(&key);
	tb_free(&list);
	check(st == AEROSPIKE_OK, "put", "deep-empty", NULL);

	if (st != AEROSPIKE_OK) {
		fprintf(stderr, "  %d - %s\n", err.code, err.message);
	}

	return g_failures == 0 ? 0 : 1;
}


//==========================================================
// Language-specific blobs.
//

#define LANG_SET "lang"
#define MAX_LANG_FINDINGS 2

// A record of the language blob data set: one bin, as loaded and as
// --language-blob-fix and --vector-fix leave it, and its report findings.
typedef struct lrec_s {
	const char *key;
	as_bytes_type type;
	tbuf orig;
	as_bytes_type fixed_type;
	tbuf fixed;
	// "mode fixable label", as print_report_lines() writes them.
	const char *findings[MAX_LANG_FINDINGS];
	bool any_map_key; // only servers before 7.1 store it
	bool cdt; // a list/map
	bool fixable; // its language blobs can be fixed
} lrec;

static lrec g_lrecs[16];
static uint32_t g_n_lrecs;

// A Java serialization stream: the magic, the version, and a short string.
static const uint8_t JAVA_STREAM[] = {
	0xac, 0xed, 0x00, 0x05, 0x74, 0x00, 0x02, 'h', 'i'
};

static lrec *
add_lrec(const char *key, as_bytes_type type)
{
	lrec *r = &g_lrecs[g_n_lrecs++];

	r->key = key;
	r->type = type;
	r->fixed_type = type;
	r->cdt = type == AS_BYTES_LIST || type == AS_BYTES_MAP;

	return r;
}

// A list/map built twice, with sub as the language blob's type byte, and as
// the fix leaves it.
typedef void (*lang_builder)(tbuf *tb, uint8_t sub);

static void
lang_cdt(const char *key, as_bytes_type type, lang_builder f, bool fixable,
		bool any_map_key)
{
	lrec *r = add_lrec(key, type);

	f(&r->orig, AS_BYTES_JAVA);
	f(&r->fixed, fixable ? AS_BYTES_BLOB : AS_BYTES_JAVA);
	r->fixable = fixable;
	r->any_map_key = any_map_key;
	r->findings[0] = fixable ? "- 1 List/Map bins with language blobs" :
			"- 0 List/Map bins with language blobs";
}

// [1, java]
static void
lb_list(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 2);
	mp_int(tb, 1);
	mp_raw(tb, sub, JAVA_STREAM, sizeof(JAVA_STREAM));
}

// {"k": java}
static void
lb_map(tbuf *tb, uint8_t sub)
{
	mp_map(tb, 1);
	mp_str(tb, "k");
	mp_raw(tb, sub, JAVA_STREAM, sizeof(JAVA_STREAM));
}

// [[{1: java}]]
static void
lb_nested(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 1);
	mp_list(tb, 1);
	mp_map(tb, 1);
	mp_int(tb, 1);
	mp_raw(tb, sub, JAVA_STREAM, sizeof(JAVA_STREAM));
}

// An ordered list, [1, java]: changing the type could reorder it.
static void
lb_ordered(tbuf *tb, uint8_t sub)
{
	mp_list(tb, 3);
	tb_raw(tb, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
	mp_int(tb, 1);
	mp_raw(tb, sub, JAVA_STREAM, sizeof(JAVA_STREAM));
}

// {java: 1}: a key is never changed.
static void
lb_key(tbuf *tb, uint8_t sub)
{
	mp_map(tb, 1);
	mp_raw(tb, sub, JAVA_STREAM, sizeof(JAVA_STREAM));
	mp_int(tb, 1);
}

static void
lang_build(void)
{
	static const char *const keys[N_LANGS] = {
		"lang-java", "lang-csharp", "lang-python", "lang-ruby", "lang-php",
		"lang-erlang"
	};
	static char findings[N_LANGS][64];

	g_n_lrecs = 0;

	for (int l = 0; l < N_LANGS; l++) {
		lrec *r = add_lrec(keys[l], (as_bytes_type)(LANG_BLOB_FIRST_TYPE + l));

		if (l == LANG_JAVA) {
			tb_raw(&r->orig, JAVA_STREAM, sizeof(JAVA_STREAM));
		}
		else {
			tb_raw(&r->orig, keys[l], (uint32_t)strlen(keys[l]));
		}

		tb_raw(&r->fixed, r->orig.buf, r->orig.sz);
		r->fixed_type = AS_BYTES_BLOB;
		r->fixable = true;
		snprintf(findings[l], sizeof(findings[l]), "- 1 Language blob: %s",
				lang_blob_str((lang_blob)l));
		r->findings[0] = findings[l];
	}

	lang_cdt("lang-list", AS_BYTES_LIST, lb_list, true, false);
	lang_cdt("lang-map", AS_BYTES_MAP, lb_map, true, false);
	lang_cdt("lang-nested", AS_BYTES_LIST, lb_nested, true, false);
	lang_cdt("lang-ordered", AS_BYTES_LIST, lb_ordered, false, false);
	lang_cdt("lang-key", AS_BYTES_MAP, lb_key, false, true);
	g_lrecs[g_n_lrecs - 1].findings[1] = "keys 0 Invalid Keys";

	// [vector, ruby]: one write fixes both, with both fixes on.
	lrec *r = add_lrec("lang-vector", AS_BYTES_LIST);

	mp_list(&r->orig, 2);
	mp_vec(&r->orig, AS_BYTES_VECTOR, 1);
	mp_raw(&r->orig, AS_BYTES_RUBY, (const uint8_t *)"rb", 2);
	mp_list(&r->fixed, 2);
	mp_vec(&r->fixed, AS_BYTES_BLOB, 1);
	mp_raw(&r->fixed, AS_BYTES_BLOB, (const uint8_t *)"rb", 2);
	r->fixable = true;
	r->findings[0] = "- 1 List/Map bins with language blobs";
	r->findings[1] = "- 1 List/Map bins with vector bytes";
}

static bool
lrec_storable(const lrec *r)
{
	return ! r->any_map_key || g_any_map_key;
}

static as_status
put_lrec(aerospike *as, const char *ns, const lrec *r, as_error *err)
{
	as_key key;
	as_record rec;

	as_key_init_str(&key, ns, LANG_SET, r->key);

	// Removed first, so a reload starts the record at generation 1.
	as_error rm_err;

	aerospike_key_remove(as, &rm_err, NULL, &key);

	as_record_inita(&rec, 1);
	as_record_set_raw_typep(&rec, "b", r->orig.buf, r->orig.sz, r->type,
			false);

	as_policy_write policy;

	as_policy_write_init(&policy);
	policy.key = AS_POLICY_KEY_SEND;

	as_status st = aerospike_key_put(as, err, &policy, &key, &rec);

	as_record_destroy(&rec);
	as_key_destroy(&key);

	return st;
}

// Writes the language blob records, and prints FLAGGED, FINDING and DATA
// lines for them, and "LANG bins cdt_bins fixable": the bins of types 7 to
// 12, the lists/maps holding language blobs, and how many of those two the
// fix can change.
static int
lang_load(aerospike *as, const char *ns)
{
	uint32_t n_bins = 0;
	uint32_t n_cdt = 0;
	uint32_t n_fixable = 0;

	lang_build();

	for (uint32_t i = 0; i < g_n_lrecs; i++) {
		const lrec *r = &g_lrecs[i];

		if (! lrec_storable(r)) {
			continue;
		}

		as_error err;
		as_status st = put_lrec(as, ns, r, &err);

		if (st != AEROSPIKE_OK) {
			check(false, "stored", r->key, NULL);
			fprintf(stderr, "  %d - %s\n", err.code, err.message);
			continue;
		}

		n_bins += r->cdt ? 0 : 1;
		n_cdt += r->cdt ? 1 : 0;
		n_fixable += r->fixable ? 1 : 0;
		printf("FLAGGED %s\n", r->key);

		for (uint32_t j = 0; j < MAX_LANG_FINDINGS && r->findings[j] != NULL;
				j++) {
			printf("FINDING %s b %s\n", r->key, r->findings[j]);
		}

		uint32_t enc_sz = cf_b64_encoded_len(r->orig.sz);
		char *enc = malloc(enc_sz + 1);

		cf_b64_encode(r->orig.buf, r->orig.sz, enc);
		enc[enc_sz] = 0;
		printf("DATA %s b %s\n", r->key, enc);
		free(enc);
	}

	printf("LANG %u %u %u\n", n_bins, n_cdt, n_fixable);

	return g_failures == 0 ? 0 : 1;
}

// Checks the stored language blob records: as loaded, or as the fixes leave
// them.
static int
lang_verify(aerospike *as, const char *ns, bool fixed)
{
	lang_build();

	for (uint32_t i = 0; i < g_n_lrecs; i++) {
		const lrec *r = &g_lrecs[i];
		as_key key;
		as_error err;
		as_policy_read policy;
		as_record *rec = NULL;

		if (! lrec_storable(r)) {
			continue;
		}

		as_key_init_str(&key, ns, LANG_SET, r->key);
		as_policy_read_init(&policy);
		policy.deserialize = false;

		as_status st = aerospike_key_get(as, &err, &policy, &key, &rec);

		as_key_destroy(&key);
		check(st == AEROSPIKE_OK && bytes_are(find_bin(rec, "b"),
				fixed ? r->fixed_type : r->type, fixed ? &r->fixed : &r->orig),
				fixed ? "not as the fix leaves it" : "changed", r->key, "b");

		// The vector and language blob fixes are one write, and only to
		// records they change.
		bool changed = r->fixed_type != r->type || r->fixed.sz != r->orig.sz ||
				memcmp(r->fixed.buf, r->orig.buf, r->orig.sz) != 0;
		uint16_t gen = fixed && changed ? 2 : 1;

		g_checks++;

		if (st == AEROSPIKE_OK && rec->gen != gen) {
			g_failures++;
			fprintf(stderr, "FAIL %s: generation %u, expected %u\n", r->key,
					rec->gen, gen);
		}

		as_record_destroy(rec);
	}

	printf("lang verify %s: %u checks, %u failures\n",
			fixed ? "fixed" : "unfixed", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}


//==========================================================
// Main.
//

static void __attribute__((noreturn))
usage(void)
{
	fprintf(stderr,
			"usage: gen_vector load|verify|gencheck|bulk|deep|lang|lang-verify\n"
			"                  -h host [-p port]\n"
			"                  -n ns [--no-type16] [--no-bool] [--any-map-key]\n"
			"                  [--fixed|--unfixed] [-r records]\n");
	exit(2);
}

int
main(int argc, char **argv)
{
	if (argc < 2) {
		usage();
	}

	const char *mode = argv[1];
	const char *host = "127.0.0.1";
	const char *ns = NULL;
	uint16_t port = 3000;
	int fixed = -1;
	uint32_t n_records = 0;

	for (int i = 2; i < argc; i++) {
		if (strcmp(argv[i], "-h") == 0 && i + 1 < argc) {
			host = argv[++i];
		}
		else if (strcmp(argv[i], "-p") == 0 && i + 1 < argc) {
			port = (uint16_t)atoi(argv[++i]);
		}
		else if (strcmp(argv[i], "-n") == 0 && i + 1 < argc) {
			ns = argv[++i];
		}
		else if (strcmp(argv[i], "-r") == 0 && i + 1 < argc) {
			n_records = (uint32_t)atoi(argv[++i]);
		}
		else if (strcmp(argv[i], "--no-type16") == 0) {
			g_no_type16 = true;
		}
		else if (strcmp(argv[i], "--no-bool") == 0) {
			g_no_bool = true;
		}
		else if (strcmp(argv[i], "--any-map-key") == 0) {
			g_any_map_key = true;
		}
		else if (strcmp(argv[i], "--fixed") == 0) {
			fixed = 1;
		}
		else if (strcmp(argv[i], "--unfixed") == 0) {
			fixed = 0;
		}
		else {
			usage();
		}
	}

	if (ns == NULL) {
		usage();
	}

	as_config cfg;
	as_error err;
	aerospike as;

	as_config_init(&cfg);
	as_config_add_host(&cfg, host, port);
	aerospike_init(&as, &cfg);

	if (aerospike_connect(&as, &err) != AEROSPIKE_OK) {
		fprintf(stderr, "connect: %d - %s\n", err.code, err.message);
		return 1;
	}

	build();

	int rc;

	if (strcmp(mode, "load") == 0) {
		rc = load(&as, ns);
	}
	else if (strcmp(mode, "verify") == 0 && fixed >= 0) {
		rc = verify(&as, ns, fixed == 1);
	}
	else if (strcmp(mode, "gencheck") == 0) {
		rc = gencheck(&as, ns);
	}
	else if (strcmp(mode, "bulk") == 0 && n_records != 0) {
		rc = bulk(&as, ns, n_records);
	}
	else if (strcmp(mode, "lang") == 0) {
		rc = lang_load(&as, ns);
	}
	else if (strcmp(mode, "lang-verify") == 0 && fixed >= 0) {
		rc = lang_verify(&as, ns, fixed == 1);
	}
	else if (strcmp(mode, "deep") == 0) {
		rc = deep(&as, ns);
	}
	else {
		usage();
	}

	aerospike_close(&as, &err);
	aerospike_destroy(&as);

	return rc;
}
