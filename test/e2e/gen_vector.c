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
//   load      writes the records, and prints the counts asvalidation should
//             report for them
//   verify    checks the stored records against what was loaded (--unfixed)
//             or what --vector-fix should leave (--fixed)
//   gencheck  calls vector_fix_record() directly to check that it doesn't
//             overwrite a record updated or deleted since it was read, and
//             doesn't patch a vector in an ordered list
//   bulk      writes -r flagged records of about 64 KiB each, to set "vec-bulk"
//
// --no-type16 says the server refuses particle type 16 (server 5.7). Records
// holding a type-16 bin must then be refused, and the rest stored.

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
#include <aerospike/as_record.h>

#include <backup.h>
#include <vector_check.h>
#include <vector_fix.h>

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
	BIN_INT,
	BIN_BOOL,
	BIN_HLL // an empty HyperLogLog, left alone
} bin_class;

typedef struct wbuf_s {
	uint8_t *buf;
	uint32_t sz;
	uint32_t cap;
} wbuf;

typedef struct tbin_s {
	const char *name;
	bin_class cls;
	as_bytes_type type;
	vector_result rule; // BIN_VALID and BIN_MALFORMED
	wbuf orig; // as loaded
	wbuf fixed; // BIN_CDT: as --vector-fix should leave it
	int64_t ival;
} tbin;

typedef struct trec_s {
	const char *key;
	uint32_t n_bins;
	tbin bins[MAX_BINS];
} trec;

typedef void (*cdt_builder)(wbuf *w, uint8_t sub);

static void vec(wbuf *w, uint8_t version, uint8_t type, uint32_t dims,
		uint32_t n, uint64_t bits);

static trec g_recs[64];
static uint32_t g_n_recs;
static bool g_no_type16;
static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers - buffers and msgpack.
//

static void
w_u8(wbuf *w, uint8_t b)
{
	if (w->sz == w->cap) {
		w->cap = w->cap == 0 ? 64 : w->cap * 2;
		w->buf = realloc(w->buf, w->cap);

		if (w->buf == NULL) {
			fprintf(stderr, "out of memory\n");
			exit(1);
		}
	}

	w->buf[w->sz++] = b;
}

static void
w_raw(wbuf *w, const void *p, uint32_t sz)
{
	for (uint32_t i = 0; i < sz; i++) {
		w_u8(w, ((const uint8_t *)p)[i]);
	}
}

static void
w_le(wbuf *w, uint64_t v, uint32_t n)
{
	for (uint32_t i = 0; i < n; i++) {
		w_u8(w, (uint8_t)(v >> (8 * i)));
	}
}

static void
mp_list(wbuf *w, uint8_t n)
{
	w_u8(w, (uint8_t)(0x90 | n));
}

static void
mp_map(wbuf *w, uint8_t n)
{
	w_u8(w, (uint8_t)(0x80 | n));
}

static void
mp_int(wbuf *w, uint8_t v)
{
	w_u8(w, v & 0x7f);
}

// A string/blob: the shortest msgpack header, as clients write it and servers
// store it, then the Aerospike subtype byte, then the data. Servers rewrite
// longer headers to the shortest, so the stored bytes would differ.
static void
mp_raw(wbuf *w, uint8_t sub, const uint8_t *data, uint32_t sz)
{
	uint32_t len = sz + 1;

	if (len < 32) {
		w_u8(w, (uint8_t)(0xa0 | len));
	}
	else if (len < 256) {
		w_u8(w, 0xd9);
		w_u8(w, (uint8_t)len);
	}
	else {
		w_u8(w, 0xda);
		w_u8(w, (uint8_t)(len >> 8));
		w_u8(w, (uint8_t)len);
	}

	w_u8(w, sub);
	w_raw(w, data, sz);
}

static void
mp_str(wbuf *w, const char *s)
{
	mp_raw(w, AS_BYTES_STRING, (const uint8_t *)s, (uint32_t)strlen(s));
}

// A valid float vector of 'dims' dimensions, all 1.0. With subtype 16 a
// list/map may not hold it; with subtype 4 it's a plain blob. One dimension
// takes a fixraw header, 8 an 8-bit length and 64 a 16-bit length.
static void
mp_vec(wbuf *w, uint8_t sub, uint32_t dims)
{
	wbuf v = { 0 };

	vec(&v, 1, FLOAT, dims, dims, 0x3f800000);
	mp_raw(w, sub, v.buf, v.sz);
	free(v.buf);
}

// A version 'version' vector of element type 'type' whose header says 'dims'
// dimensions, followed by 'n' elements 'bits' (4 bytes each for a bad type).
static void
vec(wbuf *w, uint8_t version, uint8_t type, uint32_t dims, uint32_t n,
		uint64_t bits)
{
	uint32_t esz = type == FLOAT16 ? 2 : type == DOUBLE ? 8 : 4;

	w_u8(w, version);
	w_u8(w, type);
	w_le(w, dims, 4);

	for (uint32_t i = 0; i < n; i++) {
		w_le(w, bits, esz);
	}
}


//==========================================================
// Helpers - the data set.
//

static void
cdt_list_d1(wbuf *w, uint8_t sub)
{
	mp_list(w, 3);
	mp_int(w, 1);
	mp_vec(w, sub, 1);
	mp_str(w, "s");
}

static void
cdt_list_d2(wbuf *w, uint8_t sub)
{
	mp_list(w, 1);
	mp_list(w, 2);
	mp_vec(w, sub, 8);
	mp_int(w, 2);
}

static void
cdt_list_d5(wbuf *w, uint8_t sub)
{
	for (uint32_t i = 0; i < 5; i++) {
		mp_list(w, 1);
	}

	mp_vec(w, sub, 64);
}

static void
cdt_map_d1(wbuf *w, uint8_t sub)
{
	mp_map(w, 1);
	mp_str(w, "a");
	mp_vec(w, sub, 1);
}

static void
cdt_map_d3(wbuf *w, uint8_t sub)
{
	mp_map(w, 1);
	mp_str(w, "a");
	mp_map(w, 1);
	mp_str(w, "b");
	mp_list(w, 1);
	mp_vec(w, sub, 8);
}

// Three vectors in one bin, around a plain blob.
static void
cdt_multi(wbuf *w, uint8_t sub)
{
	mp_list(w, 2);
	mp_map(w, 2);
	mp_int(w, 1);
	mp_vec(w, sub, 1);
	mp_int(w, 2);
	mp_vec(w, AS_BYTES_BLOB, 8);
	mp_list(w, 1);
	mp_vec(w, sub, 64);
}

// Blobs and strings only - 16 appears, but never as a subtype.
static void
cdt_clean(wbuf *w, uint8_t sub)
{
	(void)sub;

	static const uint8_t data[] = { 0x10, 0x10 };

	mp_list(w, 3);
	mp_raw(w, AS_BYTES_BLOB, data, sizeof(data));
	mp_str(w, "s");
	mp_map(w, 1);
	mp_int(w, 1);
	mp_vec(w, AS_BYTES_BLOB, 8);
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

static void
add_vector(trec *r, const char *name, uint8_t version, uint8_t type,
		uint32_t dims, uint32_t n, uint64_t bits)
{
	tbin *b = add_bin(r, name, BIN_VALID, AS_BYTES_VECTOR);

	vec(&b->orig, version, type, dims, n, bits);
	b->rule = vector_check(b->orig.buf, b->orig.sz);
	b->cls = b->rule == VECTOR_OK ? BIN_VALID : BIN_MALFORMED;
}

static void
add_cdt(trec *r, const char *name, as_bytes_type type, cdt_builder f)
{
	tbin *b = add_bin(r, name, BIN_CDT, type);

	f(&b->orig, AS_BYTES_VECTOR);
	f(&b->fixed, AS_BYTES_BLOB);
	b->cls = memcmp(b->orig.buf, b->fixed.buf, b->orig.sz) == 0 ?
			BIN_CLEAN : BIN_CDT;
}

static void
build(void)
{
	trec *r;

	// Valid vectors, one per element type. int32 bit patterns are never
	// non-finite.
	add_vector(add_rec("valid-f16"), "v", 1, FLOAT16, 3, 3, 0x3c00);
	add_vector(add_rec("valid-i32"), "v", 1, INT32, 4, 4, 0x7f800000);
	add_vector(add_rec("valid-f32"), "v", 1, FLOAT, 2, 2, 0x3f800000);
	add_vector(add_rec("valid-f64"), "v", 1, DOUBLE, 2, 2, 0x3ff0000000000000);

	// One malformed vector per rule, in the server's order.
	r = add_rec("short");
	tbin *b = add_bin(r, "v", BIN_MALFORMED, AS_BYTES_VECTOR);

	w_raw(&b->orig, (const uint8_t[]){ 1, FLOAT, 1 }, 3);
	b->rule = VECTOR_SHORT;

	add_vector(add_rec("version"), "v", 2, FLOAT, 1, 1, 0x3f800000);
	add_vector(add_rec("element-type"), "v", 1, 5, 1, 1, 0);
	add_vector(add_rec("no-dimensions"), "v", 1, FLOAT, 0, 0, 0);
	add_vector(add_rec("too-many-dimensions"), "v", 1, DOUBLE, 32769, 0, 0);
	add_vector(add_rec("size"), "v", 1, FLOAT, 3, 2, 0x3f800000);
	add_vector(add_rec("non-finite-f32"), "v", 1, FLOAT, 2, 2, 0x7fc00000);
	add_vector(add_rec("non-finite-f16"), "v", 1, FLOAT16, 2, 2, 0x7c00);
	add_vector(add_rec("non-finite-f64"), "v", 1, DOUBLE, 1, 1,
			0xfff0000000000000);

	// Plain blobs: the bytes of a malformed vector, and a leading 16.
	r = add_rec("blob");
	b = add_bin(r, "b", BIN_CLEAN, AS_BYTES_BLOB);
	vec(&b->orig, 1, FLOAT, 3, 2, 0x3f800000);

	r = add_rec("blob16");
	b = add_bin(r, "b", BIN_CLEAN, AS_BYTES_BLOB);
	w_raw(&b->orig, (const uint8_t[]){ 0x10, 1, 2, 3 }, 4);

	// Lists and maps holding vector bytes, at several depths.
	add_cdt(add_rec("list-depth-1"), "l", AS_BYTES_LIST, cdt_list_d1);
	add_cdt(add_rec("list-depth-2"), "l", AS_BYTES_LIST, cdt_list_d2);
	add_cdt(add_rec("list-depth-5"), "l", AS_BYTES_LIST, cdt_list_d5);
	add_cdt(add_rec("map-value-depth-1"), "m", AS_BYTES_MAP, cdt_map_d1);
	add_cdt(add_rec("map-value-depth-3"), "m", AS_BYTES_MAP, cdt_map_d3);
	add_cdt(add_rec("list-map-multi"), "l", AS_BYTES_LIST, cdt_multi);
	add_cdt(add_rec("list-clean"), "l", AS_BYTES_LIST, cdt_clean);

	// One record with all of it: one write fixes v and l, and ok stays.
	r = add_rec("mixed");
	add_vector(r, "v", 0, FLOAT, 1, 1, 0x3f800000);
	add_vector(r, "ok", 1, FLOAT, 1, 1, 0x3f800000);
	add_cdt(r, "l", AS_BYTES_LIST, cdt_list_d2);
	add_cdt(r, "c", AS_BYTES_LIST, cdt_clean);
	b = add_bin(r, "i", BIN_INT, AS_BYTES_INTEGER);
	b->ival = 7;

	// The output file must hold every bin type of a flagged record.
	r = add_rec("other-bin-types");
	add_cdt(r, "l", AS_BYTES_LIST, cdt_list_d1);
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
	return ! (g_no_type16 && rec_has_type16(r));
}

static void
fail(const char *fmt_str, const char *key, const char *bin)
{
	g_failures++;
	fprintf(stderr, "FAIL %s", key);

	if (bin != NULL) {
		fprintf(stderr, " bin %s", bin);
	}

	fprintf(stderr, ": %s\n", fmt_str);
}

static void
check(bool ok, const char *what, const char *key, const char *bin)
{
	g_checks++;

	if (! ok) {
		fail(what, key, bin);
	}
}

// Writes the record in one operation, so its generation is 1.
static as_status
put_rec(aerospike *as, const char *ns, const trec *r, as_error *err)
{
	as_key key;
	as_operations ops;
	as_policy_operate op;

	as_key_init_str(&key, ns, SET, r->key);
	as_policy_operate_init(&op);
	op.key = AS_POLICY_KEY_SEND;

	as_error rm_err;

	aerospike_key_remove(as, &rm_err, NULL, &key);

	as_operations_inita(&ops, r->n_bins);
	ops.ttl = TTL;

	for (uint32_t i = 0; i < r->n_bins; i++) {
		const tbin *b = &r->bins[i];

		if (b->cls == BIN_INT) {
			as_operations_add_write_int64(&ops, b->name, b->ival);
		}
		else if (b->cls == BIN_BOOL) {
			as_operations_add_write_bool(&ops, b->name, b->ival != 0);
		}
		else if (b->cls == BIN_HLL) {
			as_operations_hll_init(&ops, b->name, NULL, NULL, 4);
		}
		else {
			as_bytes *v = as_bytes_new_wrap(b->orig.buf, b->orig.sz, false);

			as_bytes_set_type(v, b->type);
			as_operations_add_write(&ops, b->name, (as_bin_value *)v);
		}
	}

	as_record *res = NULL;
	as_status st = aerospike_key_operate(as, err, &op, &key, &ops, &res);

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
	as_policy_read rp;
	as_record *rec = NULL;

	as_key_init_str(&key, ns, SET, key_str);
	as_policy_read_init(&rp);
	rp.deserialize = false;

	*st = aerospike_key_get(as, &err, &rp, &key, &rec);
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
bytes_are(as_bin *bin, as_bytes_type type, const wbuf *want)
{
	if (bin == NULL || bin->valuep == NULL ||
			as_val_type(bin->valuep) != AS_BYTES) {
		return false;
	}

	as_bytes *b = (as_bytes *)bin->valuep;

	return as_bytes_get_type(b) == type && as_bytes_size(b) == want->sz &&
			memcmp(as_bytes_get(b), want->buf, want->sz) == 0;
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

		bool flagged = false;

		for (uint32_t j = 0; j < r->n_bins; j++) {
			const tbin *b = &r->bins[j];

			if (b->type == AS_BYTES_VECTOR) {
				n_bins++;
				n_valid += b->cls == BIN_VALID ? 1 : 0;
				n_rule[b->rule]++;
			}

			n_cdt += b->cls == BIN_CDT ? 1 : 0;
			flagged = flagged || b->cls == BIN_MALFORMED ||
					b->cls == BIN_CDT;
		}

		if (flagged) {
			n_flagged++;
			printf("FLAGGED %s\n", r->key);
		}
	}

	printf("load: %u stored, %u refused\n", n_stored, n_refused);
	printf("EXPECT %u %u %u %u %u\n", n_bins, n_valid, n_bins - n_valid,
			n_cdt, n_flagged);
	printf("RULES");

	for (int r = VECTOR_OK + 1; r < VECTOR_N_RESULTS; r++) {
		printf(" %u", n_rule[r]);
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

		check(rec->ttl <= TTL && rec->ttl > TTL - 3600, "TTL not kept",
				r->key, NULL);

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
remove_key(aerospike *as, const char *ns, const char *key_str)
{
	as_key key;
	as_error err;

	as_key_init_str(&key, ns, SET, key_str);
	aerospike_key_remove(as, &err, NULL, &key);
	as_key_destroy(&key);
}

static int
gencheck(aerospike *as, const char *ns)
{
	bool no_type16 = g_no_type16;

	backup_config bc;
	as_status st;
	as_record rec;
	wbuf v1 = { 0 }, v2 = { 0 }, l_orig = { 0 }, l_fixed = { 0 };
	wbuf ordered = { 0 }, ok = { 0 };

	memset(&bc, 0, sizeof(bc));
	bc.cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;

	vec(&v1, 1, FLOAT, 3, 2, 0x3f800000); // size
	vec(&v2, 1, FLOAT, 1, 1, 0x7f800000); // non-finite
	vec(&ok, 1, FLOAT, 1, 1, 0x3f800000);
	cdt_list_d1(&l_orig, AS_BYTES_VECTOR);
	cdt_list_d1(&l_fixed, AS_BYTES_BLOB);
	mp_list(&ordered, 2);
	w_raw(&ordered, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
	mp_vec(&ordered, AS_BYTES_VECTOR, 1);

	uint32_t n_vec = no_type16 ? 0 : 1;

	// 1. Updated after it was read: nothing is written, both count as failed.
	remove_key(as, ns, "gc-updated");
	as_record_inita(&rec, 2);

	if (! no_type16) {
		as_record_set_raw_typep(&rec, "v", v1.buf, v1.sz, AS_BYTES_VECTOR,
				false);
	}

	as_record_set_raw_typep(&rec, "l", l_orig.buf, l_orig.sz, AS_BYTES_LIST,
			false);
	put_bins(as, ns, "gc-updated", &rec);

	as_record *stale = get_raw(as, ns, "gc-updated", &st);

	if (! no_type16) {
		as_record_set_raw_typep(&rec, "v", v2.buf, v2.sz, AS_BYTES_VECTOR,
				false);
	}

	put_bins(as, ns, "gc-updated", &rec);
	as_record_destroy(&rec);

	check(stale != NULL && ! vector_fix_record(as, stale, &bc),
			"fix of a stale read succeeded", "gc-updated", NULL);
	check(bc.vector_fixed == 0 && bc.vector_fix_failed == n_vec &&
			bc.cdt_vector_fixed == 0 && bc.cdt_vector_fix_failed == 1,
			"counted as fixed", "gc-updated", NULL);
	check(stale != NULL && (no_type16 ||
			bytes_are(find_bin(stale, "v"), AS_BYTES_VECTOR, &v1)) &&
			bytes_are(find_bin(stale, "l"), AS_BYTES_LIST, &l_orig),
			"the stale read was changed", "gc-updated", NULL);

	as_record *cur = get_raw(as, ns, "gc-updated", &st);

	check(cur != NULL && cur->gen == 2 && (no_type16 ||
			bytes_are(find_bin(cur, "v"), AS_BYTES_VECTOR, &v2)) &&
			bytes_are(find_bin(cur, "l"), AS_BYTES_LIST, &l_orig),
			"overwrote the update", "gc-updated", NULL);

	// 2. Read again, the fix goes through and the read matches the write.
	memset(&bc, 0, sizeof(bc));
	bc.cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;

	check(cur != NULL && vector_fix_record(as, cur, &bc), "fix failed",
			"gc-updated", NULL);
	check(bc.vector_fixed == n_vec && bc.cdt_vector_fixed == 1 &&
			bc.vector_fix_failed + bc.cdt_vector_fix_failed == 0,
			"counters", "gc-updated", NULL);
	check(cur != NULL && (no_type16 ||
			bytes_are(find_bin(cur, "v"), AS_BYTES_BLOB, &v2)) &&
			bytes_are(find_bin(cur, "l"), AS_BYTES_LIST, &l_fixed),
			"the read doesn't match the write", "gc-updated", NULL);

	as_record *after = get_raw(as, ns, "gc-updated", &st);

	check(after != NULL && after->gen == 3 && (no_type16 ||
			bytes_are(find_bin(after, "v"), AS_BYTES_BLOB, &v2)) &&
			bytes_are(find_bin(after, "l"), AS_BYTES_LIST, &l_fixed),
			"not fixed", "gc-updated", NULL);

	as_record_destroy(stale);
	as_record_destroy(cur);
	as_record_destroy(after);

	// 3. Deleted after it was read: not recreated.
	memset(&bc, 0, sizeof(bc));
	bc.cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;
	remove_key(as, ns, "gc-deleted");
	as_record_inita(&rec, 1);
	as_record_set_raw_typep(&rec, "l", l_orig.buf, l_orig.sz, AS_BYTES_LIST,
			false);
	put_bins(as, ns, "gc-deleted", &rec);
	as_record_destroy(&rec);

	as_record *gone = get_raw(as, ns, "gc-deleted", &st);

	remove_key(as, ns, "gc-deleted");

	check(gone != NULL && ! vector_fix_record(as, gone, &bc),
			"fix of a deleted record succeeded", "gc-deleted", NULL);
	check(bc.cdt_vector_fix_failed == 1, "counters", "gc-deleted", NULL);
	as_record_destroy(gone);
	gone = get_raw(as, ns, "gc-deleted", &st);
	check(gone == NULL && st == AEROSPIKE_ERR_RECORD_NOT_FOUND, "recreated",
			"gc-deleted", NULL);
	as_record_destroy(gone);

	// 4. A vector in an ordered list isn't patched, but the record's other
	// bins are still fixed. A valid vector bin is left alone.
	memset(&bc, 0, sizeof(bc));
	bc.cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;
	remove_key(as, ns, "gc-ordered");
	as_record_inita(&rec, 3);
	as_record_set_raw_typep(&rec, "o", ordered.buf, ordered.sz, AS_BYTES_LIST,
			false);

	if (! no_type16) {
		as_record_set_raw_typep(&rec, "v", v1.buf, v1.sz, AS_BYTES_VECTOR,
				false);
		as_record_set_raw_typep(&rec, "ok", ok.buf, ok.sz, AS_BYTES_VECTOR,
				false);
	}

	put_bins(as, ns, "gc-ordered", &rec);
	as_record_destroy(&rec);

	as_record *ord = get_raw(as, ns, "gc-ordered", &st);

	check(ord != NULL && ! vector_fix_record(as, ord, &bc),
			"reported the ordered list fixed", "gc-ordered", NULL);
	check(bc.cdt_vector_fix_failed == 1 && bc.cdt_vector_fixed == 0 &&
			bc.vector_fixed == n_vec && bc.vector_fix_failed == 0, "counters",
			"gc-ordered", NULL);
	as_record_destroy(ord);
	ord = get_raw(as, ns, "gc-ordered", &st);
	check(ord != NULL && ord->gen == 1 + n_vec &&
			bytes_are(find_bin(ord, "o"), AS_BYTES_LIST, &ordered) &&
			(no_type16 || (bytes_are(find_bin(ord, "v"), AS_BYTES_BLOB, &v1) &&
					bytes_are(find_bin(ord, "ok"), AS_BYTES_VECTOR, &ok))),
			"wrong bins written", "gc-ordered", NULL);
	as_record_destroy(ord);

	// 5. Nothing to fix: no write.
	if (! no_type16) {
		memset(&bc, 0, sizeof(bc));
		bc.cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;
		remove_key(as, ns, "gc-valid");
		as_record_inita(&rec, 1);
		as_record_set_raw_typep(&rec, "ok", ok.buf, ok.sz, AS_BYTES_VECTOR,
				false);
		put_bins(as, ns, "gc-valid", &rec);
		as_record_destroy(&rec);

		as_record *valid = get_raw(as, ns, "gc-valid", &st);

		check(valid != NULL && vector_fix_record(as, valid, &bc),
				"a valid vector isn't clear", "gc-valid", NULL);
		as_record_destroy(valid);
		valid = get_raw(as, ns, "gc-valid", &st);
		check(valid != NULL && valid->gen == 1 &&
				bc.vector_fixed + bc.vector_fix_failed == 0, "written",
				"gc-valid", NULL);
		as_record_destroy(valid);
	}

	printf("gencheck: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}


//==========================================================
// Main.
//

static int
bulk(aerospike *as, const char *ns, uint32_t n_records)
{
	static uint8_t blob[60000];
	wbuf list = { 0 };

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

	free(list.buf);
	printf("bulk: %u records, %u failures\n", n_records, g_failures);

	return g_failures == 0 ? 0 : 1;
}

static void
usage(void)
{
	fprintf(stderr,
			"usage: gen_vector load|verify|gencheck|bulk -h host [-p port] -n ns\n"
			"                  [--no-type16] [--fixed|--unfixed] [-r records]\n");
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
	else {
		usage();
		rc = 2;
	}

	aerospike_close(&as, &err);
	aerospike_destroy(&as);

	return rc;
}
