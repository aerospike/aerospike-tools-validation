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

// Differential tests: cdt_walk() against two existing implementations on
// random input.
// - Strict rule: the client's msgpack deserializer (as_unpack_val) must fail
//   exactly when the walk reports OVER or EMPTY_OVER.
// - Key rule: the map-key check asvalidation used before the walker (a
//   recursive function, copied below unchanged) must fail exactly when the walk
//   reports INVALID_KEY. Inputs stay shallow so it cannot overflow the stack.
// - Duplicate keys: cdt_need_fix() must find a duplicate map key exactly when
//   the pairwise check asvalidation used before (copied below unchanged) does,
//   and in maps of distinct keys, exactly when one key was planted again in
//   another encoding. Enough of the cases must go through the sort.

#include <stdio.h>
#include <stdlib.h>

#include <aerospike/as_msgpack.h>
#include <aerospike/as_val.h>

#include <cdt_check.h>
#include <cdt_walk.h>

#include "msgpack_in.h"

#include "test_buf.h"

//==========================================================
// Typedefs & constants.
//

#define N_STRICT_CASES 50000
#define N_KEY_CASES 50000
#define N_DUP_CASES 20000
#define SORTED_MIN 8 // DUP_KEY_SORT_MIN in cdt_check.c
#define MAX_PRINTED 5

typedef struct gen_cfg_s {
	uint32_t spine_depth; // one path reaches exactly this level
	uint32_t max_depth; // nothing goes deeper than this
	bool any_keys; // keys of every type, otherwise unique ints and strings
} gen_cfg;

static uint64_t g_rng;
static uint32_t g_key_seq;


//==========================================================
// Reference: the map-key check from before the walker.
//

static bool
map_is_key(const uint8_t *buf, uint32_t buf_sz)
{
	msgpack_in mp = {
			.buf = (uint8_t *)buf,
			.buf_sz = buf_sz
	};

	msgpack_type type = msgpack_peek_type(&mp);

	switch (type) {
	case MSGPACK_TYPE_NEGINT:
	case MSGPACK_TYPE_INT:
	case MSGPACK_TYPE_STRING:
		return true;
	case MSGPACK_TYPE_BYTES: {
		uint32_t len;
		const uint8_t *b = msgpack_get_bin(&mp, &len);

		if (b == NULL || len == 0 || *b != AS_BYTES_BLOB) {
			break;
		}

		return true;
	}
	default:
		break;
	}

	return false;
}

static const uint8_t *
old_check_map_keys(const uint8_t *b, const uint8_t *end)
{
	bool has_nonstorage = false;
	bool not_compact = false;
	uint32_t count = 1;
	msgpack_type type;
	const uint8_t *next_b = msgpack_parse(b, end, &count, &type,
			&has_nonstorage, &not_compact);
	uint32_t ele_count = count - 1;

	if (next_b == NULL) {
		return NULL;
	}

	switch (type) {
	case MSGPACK_TYPE_LIST:
	case MSGPACK_TYPE_MAP:
		break;
	default:
		return next_b;
	}

	if (ele_count == 0) {
		return next_b;
	}

	if (msgpack_buf_peek_type(next_b, (uint32_t)(end - next_b)) ==
			MSGPACK_TYPE_EXT) {
		msgpack_type type2;
		next_b = msgpack_parse(next_b, end, &count, &type2, &has_nonstorage,
				&not_compact);

		if (next_b == NULL) {
			return NULL;
		}

		if (type == MSGPACK_TYPE_MAP) {
			next_b = msgpack_parse(next_b, end, &count, &type2, &has_nonstorage,
					&not_compact);
			ele_count--;

			if (next_b == NULL) {
				return NULL;
			}
		}

		ele_count--;
	}

	if (type == MSGPACK_TYPE_LIST) {
		for (uint32_t i = 0; i < ele_count; i++) {
			next_b = old_check_map_keys(next_b, end);

			if (next_b == NULL) {
				return NULL;
			}
		}
	}
	else { // MAPs
		ele_count /= 2;

		for (uint32_t i = 0; i < ele_count; i++) {
			if (! map_is_key(next_b, (uint32_t)(end - next_b))) {
				return NULL;
			}

			next_b = old_check_map_keys(next_b, end);

			if (next_b == NULL) {
				return NULL;
			}

			next_b = old_check_map_keys(next_b, end);

			if (next_b == NULL) {
				return NULL;
			}
		}
	}

	return next_b;
}


//==========================================================
// Reference: the pairwise duplicate-key check from before the sort.
//

static bool
old_dup_key_check(uint32_t ele_count, const uint8_t *contents,
		uint32_t content_sz)
{
	if (ele_count <= 1) {
		return false;
	}

	msgpack_in mp = {
			.buf = contents,
			.buf_sz = content_sz
	};

	// Simple O(n^2 / 2) check for dup keys.
	for (uint32_t i = 1; i < ele_count; i++) {
		uint32_t cur_off = mp.offset;

		msgpack_sz_rep(&mp, 2);

		uint32_t next_off = mp.offset;
		msgpack_in rhs = mp;

		for (uint32_t j = i; j < ele_count; j++) {
			mp.offset = cur_off;

			if (msgpack_cmp(&mp, &rhs) == MSGPACK_CMP_EQUAL) {
				return true;
			}

			msgpack_sz(&rhs);
		}

		mp.offset = next_off;
	}

	return false;
}


//==========================================================
// Random input.
//

static uint64_t
rnd(void)
{
	uint64_t z = (g_rng += 0x9e3779b97f4a7c15ULL);

	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
	z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;

	return z ^ (z >> 31);
}

static uint32_t
rnd_below(uint32_t n)
{
	return (uint32_t)(rnd() % n);
}

static void
put_list_hdr(tbuf *tb, uint32_t n)
{
	if (n < 16 && rnd_below(4) != 0) {
		tb_u8(tb, (uint8_t)(0x90 | n));
	}
	else if (rnd_below(2) == 0) {
		tb_u8(tb, 0xdc);
		tb_be(tb, n, 2);
	}
	else {
		tb_u8(tb, 0xdd);
		tb_be(tb, n, 4);
	}
}

static void
put_map_hdr(tbuf *tb, uint32_t n)
{
	if (n < 16 && rnd_below(4) != 0) {
		tb_u8(tb, (uint8_t)(0x80 | n));
	}
	else if (rnd_below(2) == 0) {
		tb_u8(tb, 0xde);
		tb_be(tb, n, 2);
	}
	else {
		tb_u8(tb, 0xdf);
		tb_be(tb, n, 4);
	}
}

// Ext is only allowed where the client deserializer accepts it (as a leading
// flags element), so callers outside the strict test can ask for it.
static void
put_scalar(tbuf *tb, bool allow_ext)
{
	switch (rnd_below(allow_ext ? 12 : 10)) {
	case 0:
		tb_u8(tb, (uint8_t)rnd_below(128));
		break;
	case 1:
		tb_u8(tb, (uint8_t)(0xe0 | rnd_below(32)));
		break;
	case 2:
		tb_u8(tb, 0xd1);
		tb_be(tb, rnd(), 2);
		break;
	case 3:
		tb_u8(tb, 0xcf);
		tb_be(tb, rnd(), 8);
		break;
	case 4: // string whose bytes look like nested lists
		tb_u8(tb, 0xa5);
		tb_u8(tb, 3);
		tb_raw(tb, (const uint8_t[]){ 0x91, 0x91, 0x81, 0x90 }, 4);
		break;
	case 5:
		tb_u8(tb, 0xc4);
		tb_u8(tb, 2);
		tb_u8(tb, 4);
		tb_u8(tb, (uint8_t)rnd());
		break;
	case 6: // geojson
		tb_raw(tb, (const uint8_t[]){ 0xa5, 0x17, '{', '"', '"', '}' }, 6);
		break;
	case 7:
		tb_u8(tb, rnd_below(2) == 0 ? 0xc2 : 0xc3);
		break;
	case 8:
		tb_u8(tb, 0xc0);
		break;
	case 9:
		tb_u8(tb, 0xcb);
		tb_be(tb, rnd(), 8);
		break;
	case 10:
		tb_raw(tb, (const uint8_t[]){ 0xd6, 0x05, 0x91, 0x91, 0x91, 0x91 }, 6);
		break;
	default:
		tb_raw(tb, (const uint8_t[]){ 0xc8, 0x00, 0x02, 0x07, 0x81, 0x90 }, 6);
		break;
	}
}

static void
put_unique_key(tbuf *tb)
{
	uint32_t k = g_key_seq++;

	if (rnd_below(2) == 0) {
		tb_u8(tb, 0xce);
		tb_be(tb, k, 4);
	}
	else {
		tb_u8(tb, 0xa5);
		tb_u8(tb, 3);
		tb_be(tb, k, 4);
	}
}

static void gen_value(tbuf *tb, const gen_cfg *cfg, uint32_t level, bool spine);

static void
put_any_key(tbuf *tb, const gen_cfg *cfg, uint32_t level)
{
	static const uint8_t invalid[][4] = {
		{ 0xc0 }, { 0xc2 }, { 0xa0 }, { 0xa2, 0x17, '{' }, { 0xc4, 0x01, 0x05 },
		{ 0xd4, 0x01, 0x00 }, { 0xca, 0, 0 }, { 0xc7, 0x01, 0xff, 0x00 },
		{ 0xc7, 0x01, 0xff, 0x01 }
	};
	static const uint32_t invalid_sz[] = { 1, 1, 1, 3, 3, 3, 3, 4, 4 };

	uint32_t pick = rnd_below(20);

	if (pick < 14) {
		put_unique_key(tb);
	}
	else if (pick < 18) {
		uint32_t i = rnd_below(9);

		tb_raw(tb, invalid[i], invalid_sz[i]);

		if (i == 6) {
			tb_u8(tb, 0);
			tb_u8(tb, 0);
		}
	}
	else {
		gen_value(tb, cfg, level, false);
	}
}

// One value at 'level'. A spine value is a list/map down to cfg->spine_depth;
// off the spine, lists/maps get rarer with depth and stop at cfg->max_depth.
static void
gen_value(tbuf *tb, const gen_cfg *cfg, uint32_t level, bool spine)
{
	bool container = spine ||
			(level <= cfg->max_depth && rnd_below(level + 2) < 2);

	if (! container) {
		put_scalar(tb, cfg->any_keys);
		return;
	}

	static const uint8_t map_flags[] = { 0x01, 0x03, 0x08 };

	bool is_map = rnd_below(2) == 0;
	bool at_end = spine && level == cfg->spine_depth;
	bool flags = rnd_below(3) == 0;
	// A persist index carries content in the ext; only the top level has one.
	uint8_t flag_bits = is_map ? map_flags[rnd_below(3)] : 0x01;
	bool persist = flags && level == 1 && rnd_below(2) == 0;
	uint32_t n = at_end && rnd_below(2) == 0 ? 0 : rnd_below(4);

	if (spine && ! at_end && n == 0) {
		n = 1;
	}

	uint32_t spine_ix = spine && ! at_end ? rnd_below(n) : UINT32_MAX;

	if (is_map) {
		put_map_hdr(tb, n + (flags ? 1 : 0));

		if (persist) {
			tb_raw(tb, (const uint8_t[]){ 0xc7, 0x02 }, 2);
			tb_u8(tb, (uint8_t)(0x10 | flag_bits));
			tb_raw(tb, (const uint8_t[]){ 0x91, 0x81, 0xc0 }, 3);
		}
		else if (flags) {
			tb_raw(tb, (const uint8_t[]){ 0xc7, 0x00 }, 2);
			tb_u8(tb, flag_bits);
			tb_u8(tb, 0xc0);
		}

		for (uint32_t i = 0; i < n; i++) {
			uint32_t key_off = tb->sz;

			if (cfg->any_keys) {
				put_any_key(tb, cfg, level + 1);
			}
			else {
				put_unique_key(tb);
			}

			// An ext as the first key is the ordered-map meta key; stored data
			// only ever has a scalar meta value.
			uint8_t kb = tb->buf[key_off];
			const uint8_t *k = tb->buf + key_off;
			bool marker = kb == 0xc7 && k[1] == 1 && k[2] == 0xff && k[3] <= 1;
			bool meta_key = i == 0 && ! flags && ! persist && ! marker &&
					((kb >= 0xc7 && kb <= 0xc9) || (kb >= 0xd5 && kb <= 0xd8));

			if (meta_key) {
				put_scalar(tb, false);
			}
			else {
				gen_value(tb, cfg, level + 1, i == spine_ix);
			}
		}
	}
	else {
		put_list_hdr(tb, n + (flags ? 1 : 0));

		if (persist) {
			tb_raw(tb, (const uint8_t[]){ 0xc7, 0x02, 0x11, 0x91, 0x91 }, 5);
		}
		else if (flags) {
			tb_raw(tb, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
		}

		for (uint32_t i = 0; i < n; i++) {
			gen_value(tb, cfg, level + 1, i == spine_ix);
		}
	}
}


//==========================================================
// Tests.
//

static void
print_hex(const tbuf *tb)
{
	for (uint32_t i = 0; i < tb->sz && i < 96; i++) {
		fprintf(stderr, "%02x", tb->buf[i]);
	}

	fprintf(stderr, tb->sz > 96 ? "...\n" : "\n");
}

static bool
unpack_ok(const tbuf *tb, uint32_t *consumed)
{
	as_unpacker pk = { .buffer = tb->buf, .offset = 0, .length = tb->sz };
	as_val *v = NULL;
	int rv = as_unpack_val(&pk, &v);

	if (v != NULL) {
		as_val_destroy(v);
	}

	*consumed = (uint32_t)pk.offset;

	return rv == 0;
}

static bool
client_has_depth_limit(void)
{
	tbuf tb = { 0 };

	for (uint32_t i = 0; i < 64; i++) {
		tb_u8(&tb, 0x91);
	}

	tb_u8(&tb, 0x90);

	uint32_t consumed;
	bool ok = unpack_ok(&tb, &consumed);

	tb_free(&tb);

	return ! ok;
}

static uint32_t
test_strict(void)
{
	if (! client_has_depth_limit()) {
		printf("test_cdt_diff: SKIP strict rule, this client's deserializer has "
				"no depth limit (needs client 7.6.0+)\n");
		return 0;
	}

	uint32_t failures = 0;
	uint32_t n_fail = 0;

	for (uint32_t c = 0; c < N_STRICT_CASES; c++) {
		gen_cfg cfg = {
			.spine_depth = 55 + rnd_below(16),
			.max_depth = 70
		};
		tbuf tb = { 0 };

		gen_value(&tb, &cfg, 1, true);

		cdt_walk_result res;
		uint32_t consumed;
		bool client_ok = unpack_ok(&tb, &consumed);

		cdt_walk(tb.buf, tb.sz, 64, false, &res);

		bool walk_ok = (res.flags & (CDT_WALK_OVER | CDT_WALK_EMPTY_OVER)) == 0;

		n_fail += client_ok ? 0 : 1;

		if (client_ok != walk_ok || (res.flags & CDT_WALK_CORRUPT) != 0 ||
				(walk_ok && res.sz != consumed)) {
			if (failures++ < MAX_PRINTED) {
				fprintf(stderr, "FAIL strict case %u: client %s, walk flags 0x%x "
						"depth %u sz %u/%u\n  ", c, client_ok ? "ok" : "error",
						res.flags, res.depth, res.sz, consumed);
				print_hex(&tb);
			}
		}

		tb_free(&tb);
	}

	printf("test_cdt_diff: strict rule, %u cases (%u rejected by the client), "
			"%u mismatches\n", N_STRICT_CASES, n_fail, failures);

	return failures;
}

// A key from small pools, so duplicates are common. Equal integers come in
// different encodings; rare lists, maps and doubles (NaN too) take the
// pairwise fallback.
static void
put_dup_key(tbuf *tb, uint32_t pool)
{
	uint32_t v = rnd_below(pool);

	switch (rnd_below(23)) {
	case 0 ... 5:
		if (v < 128 && rnd_below(2) == 0) {
			tb_u8(tb, (uint8_t)v);
		}
		else if (v < 128 && rnd_below(2) == 0) {
			tb_u8(tb, 0xd0);
			tb_u8(tb, (uint8_t)v);
		}
		else if (rnd_below(2) == 0) {
			tb_u8(tb, 0xcd);
			tb_be(tb, v, 2);
		}
		else {
			tb_u8(tb, 0xcf);
			tb_be(tb, v, 8);
		}
		break;
	case 6 ... 8:
		if (v < 32768) {
			tb_u8(tb, 0xd1);
			tb_be(tb, (uint64_t)(-(int64_t)v - 1), 2);
		}
		else {
			tb_u8(tb, 0xd2);
			tb_be(tb, (uint64_t)(-(int64_t)v - 1), 4);
		}
		break;
	case 9 ... 12:
		tb_u8(tb, 0xa5);
		tb_u8(tb, 3);
		tb_be(tb, v, 4);
		break;
	case 13 ... 15:
		tb_u8(tb, 0xc4);
		tb_u8(tb, 3);
		tb_u8(tb, 4);
		tb_be(tb, v, 2);
		break;
	case 16:
		tb_u8(tb, v % 3 == 0 ? 0xc0 : v % 3 == 1 ? 0xc2 : 0xc3);
		break;
	case 17:
		if (rnd_below(50) == 0) {
			tb_u8(tb, 0x92);
			tb_u8(tb, (uint8_t)(v & 0x7f));
			tb_u8(tb, 0x01);
		}
		else {
			tb_u8(tb, (uint8_t)(v & 0x7f));
		}
		break;
	case 18:
		if (rnd_below(50) == 0) {
			tb_u8(tb, 0x81);
			tb_u8(tb, (uint8_t)(v & 0x7f));
			tb_u8(tb, 0x01);
		}
		else {
			tb_u8(tb, (uint8_t)(v & 0x7f));
		}
		break;
	case 19:
		if (rnd_below(50) == 0) {
			tb_u8(tb, 0xcb);
			tb_be(tb, v % 2 == 0 ? 0x7ff8000000000000ULL : (uint64_t)v << 40, 8);
		}
		else {
			tb_u8(tb, (uint8_t)(v & 0x7f));
		}
		break;
	case 20:
		tb_u8(tb, 0xa5);
		tb_u8(tb, 0x17);
		tb_be(tb, v, 4);
		break;
	case 21:
		if (v % 2 == 0) {
			tb_u8(tb, 0xa1);
			tb_u8(tb, 3);
		}
		else {
			tb_u8(tb, 0xa0);
		}
		break;
	case 22:
		tb_u8(tb, 0xcf);
		tb_be(tb, 0x8000000000000000ULL | v, 8);
		break;
	}
}

// Kinds of sortable key, each with a value: keys of different kinds never
// compare equal, and keys of one kind compare equal exactly when their values
// do, in whichever encoding put_key() writes them.
typedef enum {
	KEY_INT,
	KEY_NEGINT,
	KEY_BIG, // above INT64_MAX
	KEY_BYTES, // with an Aerospike type byte: string, blob, language blob
	KEY_EMPTY, // empty string or blob: these compare equal
	KEY_NIL,
	KEY_TRUE,
	KEY_FALSE,
	N_KEY_KINDS
} key_kind;

typedef struct key_spec_s {
	key_kind kind;
	uint8_t bytes_type;
	uint32_t v;
} key_spec;

// Writes the key in an encoding picked at random among those that hold it.
static void
put_key(tbuf *tb, const key_spec *k)
{
	uint64_t v = k->v;

	switch (k->kind) {
	case KEY_INT: {
		static const uint8_t enc[] = {
			0x00, 0xcc, 0xcd, 0xce, 0xcf, 0xd0, 0xd1, 0xd2, 0xd3
		};
		uint8_t e;

		do {
			e = enc[rnd_below((uint32_t)sizeof(enc))];
		} while ((e == 0x00 && v >= 128) || (e == 0xcc && v >= 256) ||
				(e == 0xd0 && v >= 128) || (e == 0xd1 && v >= 32768));

		if (e == 0x00) {
			tb_u8(tb, (uint8_t)v);
			break;
		}

		tb_u8(tb, e);
		tb_be(tb, v, e == 0xcc || e == 0xd0 ? 1 :
				e == 0xcd || e == 0xd1 ? 2 : e == 0xce || e == 0xd2 ? 4 : 8);
		break;
	}
	case KEY_NEGINT: {
		uint64_t x = (uint64_t)(-(int64_t)v - 1);
		uint32_t e;

		do {
			e = rnd_below(5);
		} while ((e == 0 && v >= 32) || (e == 1 && v >= 128));

		switch (e) {
		case 0:
			tb_u8(tb, (uint8_t)(0xe0 | (x & 0x1f)));
			break;
		case 1:
			tb_u8(tb, 0xd0);
			tb_be(tb, x, 1);
			break;
		case 2:
			tb_u8(tb, 0xd1);
			tb_be(tb, x, 2);
			break;
		case 3:
			tb_u8(tb, 0xd2);
			tb_be(tb, x, 4);
			break;
		default:
			tb_u8(tb, 0xd3);
			tb_be(tb, x, 8);
			break;
		}
		break;
	}
	case KEY_BIG:
		tb_u8(tb, 0xcf);
		tb_be(tb, 0x8000000000000000ULL | v, 8);
		break;
	case KEY_BYTES: {
		// The type byte and 4 value bytes, as fixstr, str 8, str 16, bin 8 or
		// bin 16: the header family doesn't change how the key compares.
		static const uint8_t hdr[][3] = {
			{ 0xa5 }, { 0xd9, 0x05 }, { 0xda, 0x00, 0x05 }, { 0xc4, 0x05 },
			{ 0xc5, 0x00, 0x05 }
		};
		static const uint8_t hdr_sz[] = { 1, 2, 3, 2, 3 };
		uint32_t e = rnd_below((uint32_t)sizeof(hdr_sz));

		tb_raw(tb, hdr[e], hdr_sz[e]);
		tb_u8(tb, k->bytes_type);
		tb_be(tb, v, 4);
		break;
	}
	case KEY_EMPTY: {
		static const uint8_t hdr[][3] = {
			{ 0xa0 }, { 0xd9, 0x00 }, { 0xda, 0x00, 0x00 }, { 0xc4, 0x00 },
			{ 0xc5, 0x00, 0x00 }
		};
		static const uint8_t hdr_sz[] = { 1, 2, 3, 2, 3 };
		uint32_t e = rnd_below((uint32_t)sizeof(hdr_sz));

		tb_raw(tb, hdr[e], hdr_sz[e]);
		break;
	}
	case KEY_NIL:
		tb_u8(tb, 0xc0);
		break;
	case KEY_TRUE:
		tb_u8(tb, 0xc3);
		break;
	case KEY_FALSE:
		tb_u8(tb, 0xc2);
		break;
	default:
		break;
	}
}

// n distinct keys of random kinds, and in half the maps one key replaced by
// another key's kind and value, written in its own random encoding. Returns
// whether it planted that duplicate.
static bool
make_distinct_keys(key_spec *keys, uint32_t n)
{
	static const uint8_t bytes_types[] = { 3, 4, 7, 8, 9, 23 };
	bool used[N_KEY_KINDS] = { false };

	for (uint32_t i = 0; i < n; i++) {
		key_kind kind = (key_kind)rnd_below(N_KEY_KINDS);

		// The kinds with no value can each occur once.
		if (kind >= KEY_EMPTY && used[kind]) {
			kind = KEY_INT;
		}

		used[kind] = true;
		keys[i] = (key_spec){
			.kind = kind,
			.bytes_type = bytes_types[rnd_below((uint32_t)sizeof(bytes_types))],
			.v = i
		};
	}

	if (n < 2 || rnd_below(2) == 0) {
		return false;
	}

	uint32_t from = rnd_below(n);
	uint32_t to = rnd_below(n - 1);

	keys[to < from ? to : to + 1] = keys[from];

	return true;
}

// The keys of a map's contents, all of the types the sort accepts.
static bool
all_keys_sortable(const uint8_t *contents, uint32_t sz)
{
	msgpack_in mp = { .buf = contents, .buf_sz = sz };

	while (mp.offset < sz) {
		switch (msgpack_peek_type(&mp)) {
		case MSGPACK_TYPE_NIL:
		case MSGPACK_TYPE_FALSE:
		case MSGPACK_TYPE_TRUE:
		case MSGPACK_TYPE_NEGINT:
		case MSGPACK_TYPE_INT:
		case MSGPACK_TYPE_STRING:
		case MSGPACK_TYPE_BYTES:
		case MSGPACK_TYPE_GEOJSON:
			break;
		default:
			return false;
		}

		if (msgpack_sz_rep(&mp, 2) == 0) {
			return false;
		}
	}

	return true;
}

static uint32_t
test_dup_keys(void)
{
	uint32_t failures = 0;
	uint32_t n_dup = 0;
	uint32_t n_sorted = 0;
	key_spec *specs = malloc(400 * sizeof(key_spec));

	for (uint32_t c = 0; c < N_DUP_CASES; c++) {
		uint32_t n = rnd_below(4) == 0 ? 1 + rnd_below(20) : 16 + rnd_below(385);
		uint32_t pool = rnd_below(2) == 0 ? 2 * n : 100 * n;
		bool ordered = rnd_below(4) == 0;
		bool distinct = rnd_below(2) == 0;
		bool planted = distinct && make_distinct_keys(specs, n);
		tbuf tb = { 0 };

		put_map_hdr(&tb, n + (ordered ? 1 : 0));

		if (ordered) {
			tb_raw(&tb, (const uint8_t[]){ 0xc7, 0x00, 0x01, 0xc0 }, 4);
		}

		uint32_t contents = tb.sz;

		for (uint32_t i = 0; i < n; i++) {
			if (distinct) {
				put_key(&tb, &specs[i]);
			}
			else {
				put_dup_key(&tb, pool);
			}

			// Values of any size: one byte or more.
			if (rnd_below(2) == 0) {
				put_dup_key(&tb, pool);
			}
			else {
				tb_u8(&tb, (uint8_t)rnd_below(128));
			}
		}

		// What cdt_need_fix() hands the duplicate check: the pair count, and
		// the contents after the header (and after the meta pair).
		bool ref = old_dup_key_check(n, tb.buf + contents, tb.sz - contents);

		backup_config bc;
		cdt_fix cf = { NULL };

		memset(&bc, 0, sizeof(bc));

		uint8_t *bin = malloc(tb.sz);

		memcpy(bin, tb.buf, tb.sz);
		cdt_need_fix(bin, tb.sz, &cf, &bc);
		free(bin);

		// An ordered map only reaches the duplicate check when its keys are
		// out of order or equal; otherwise there is nothing to compare.
		bool reached = ! ordered || bc.cdt_map.need_fix != 0 ||
				bc.cdt_map.cf_dupkey != 0;
		bool got = bc.cdt_map.cf_dupkey != 0;

		n_dup += ref ? 1 : 0;

		if (reached && n >= SORTED_MIN &&
				all_keys_sortable(tb.buf + contents, tb.sz - contents)) {
			n_sorted++;
		}

		if (reached && (got != ref || (distinct && got != planted))) {
			if (failures++ < MAX_PRINTED) {
				fprintf(stderr, "FAIL dup case %u (%u keys%s%s): old %d, new %d\n  ",
						c, n, ordered ? ", ordered" : "",
						distinct ? planted ? ", planted" : ", distinct" : "",
						ref, got);
				print_hex(&tb);
			}
		}

		tb_free(&tb);
	}

	free(specs);

	printf("test_cdt_diff: duplicate keys, %u cases (%u with duplicates, %u "
			"sortable), %u mismatches\n", N_DUP_CASES, n_dup, n_sorted, failures);

	// The other cases compare the pairwise check with its own copy, so a
	// change to the generator must not leave too few maps the sort handles.
	// test_cdt_check checks that the sort runs on them.
	if (n_sorted < N_DUP_CASES / 3) {
		fprintf(stderr, "FAIL only %u cases are sortable\n", n_sorted);
		failures++;
	}

	return failures;
}

static uint32_t
test_keys(void)
{
	uint32_t failures = 0;
	uint32_t n_invalid = 0;

	for (uint32_t c = 0; c < N_KEY_CASES; c++) {
		gen_cfg cfg = {
			.spine_depth = 1 + rnd_below(12),
			.max_depth = 16,
			.any_keys = true
		};
		tbuf tb = { 0 };

		gen_value(&tb, &cfg, 1, true);

		cdt_walk_result res;
		const uint8_t *old_end = old_check_map_keys(tb.buf, tb.buf + tb.sz);
		bool old_ok = old_end != NULL;

		cdt_walk(tb.buf, tb.sz, CDT_WALK_MAX_DEPTH, true, &res);

		bool walk_ok = (res.flags & CDT_WALK_INVALID_KEY) == 0;

		n_invalid += old_ok ? 0 : 1;

		if (old_ok != walk_ok || (res.flags & ~CDT_WALK_INVALID_KEY) != 0 ||
				(old_ok && old_end != tb.buf + res.sz)) {
			if (failures++ < MAX_PRINTED) {
				fprintf(stderr, "FAIL key case %u: old %s, walk flags 0x%x\n  ", c,
						old_ok ? "ok" : "invalid", res.flags);
				print_hex(&tb);
			}
		}

		tb_free(&tb);
	}

	printf("test_cdt_diff: key rule, %u cases (%u with invalid keys), "
			"%u mismatches\n", N_KEY_CASES, n_invalid, failures);

	return failures;
}


//==========================================================
// Main.
//

int
main(int argc, char **argv)
{
	g_rng = argc > 1 ? strtoull(argv[1], NULL, 10) : 1;

	uint32_t failures = test_strict() + test_keys() + test_dup_keys();

	return failures == 0 ? 0 : 1;
}
