/*
 * Copyright 2015-2026 Aerospike, Inc.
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

#include <cdt_check.h>

#include <math.h>

#include "msgpack_in.h"


//==========================================================
// Typedefs & constants.
//


//==========================================================
// Functions.
//

static void
cdt_stats_add(cdt_stats *total, const cdt_stats *st)
{
	// Most bins are clean; skip the shared atomics for them.
	if ((st->need_fix | st->nf_order | st->nf_padding | st->cannot_fix |
			st->cf_dupkey | st->cf_nonstorage | st->cf_corrupt) == 0) {
		return;
	}

	atomic_add(&total->need_fix, st->need_fix);
	atomic_add(&total->nf_order, st->nf_order);
	atomic_add(&total->nf_padding, st->nf_padding);
	atomic_add(&total->cannot_fix, st->cannot_fix);
	atomic_add(&total->cf_dupkey, st->cf_dupkey);
	atomic_add(&total->cf_nonstorage, st->cf_nonstorage);
	atomic_add(&total->cf_corrupt, st->cf_corrupt);
}

static void
cdt_check_set_cannotfix(const msgpack_in *mp, cdt_fix *cf, cdt_stats *stat)
{
	cf->need_log = true;
	atomic_incr(&stat->cannot_fix);

	if (mp->has_nonstorage) {
		atomic_incr(&stat->cf_nonstorage);
	}
	else {
		atomic_incr(&stat->cf_corrupt);
	}
}

// Return true for need padding fix.
static bool
cdt_check_sz(msgpack_in *mp, uint32_t sz, cdt_fix *cf, cdt_stats *stat)
{
	if (mp->offset < sz) {
		cf->need_log = true;
		atomic_incr(&stat->need_fix);
		atomic_incr(&stat->nf_padding);
		cf->nf_padding = sz - mp->offset;
		return true;
	}

	if (mp->offset > sz) {
		atomic_incr(&stat->cannot_fix);
		atomic_incr(&stat->cf_corrupt);
	}

	return false;
}

static bool
dup_key_check_pairs(uint32_t ele_count, const uint8_t *contents,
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

// The keys were sized when they were collected, so comparing doesn't size
// them again.
static msgpack_cmp_type
key_cmp(const uint8_t *contents, uint32_t content_sz, uint32_t a, uint32_t b)
{
	const msgpack_in ma = { .buf = contents, .buf_sz = content_sz, .offset = a };
	const msgpack_in mb = { .buf = contents, .buf_sz = content_sz, .offset = b };

	return msgpack_cmp_peek(&ma, &mb);
}

// Bottom-up merge sort of the n key offsets in keys, using tmp (n entries) as
// scratch. Returns true as soon as two keys compare equal: if any two keys are
// equal, some merge compares two equal keys, so false means no duplicates. It
// never reads or writes out of bounds, whatever the comparisons return.
static bool
key_sort_find_dup(const uint8_t *contents, uint32_t content_sz, uint32_t *keys,
		uint32_t *tmp, uint32_t n)
{
	uint32_t *src = keys;
	uint32_t *dst = tmp;

	for (uint64_t width = 1; width < n; width *= 2) {
		for (uint64_t lo = 0; lo < n; lo += 2 * width) {
			uint32_t mid = (uint32_t)(lo + width < n ? lo + width : n);
			uint32_t hi = (uint32_t)(lo + 2 * width < n ? lo + 2 * width : n);
			uint32_t i = (uint32_t)lo;
			uint32_t j = mid;
			uint32_t k = (uint32_t)lo;

			while (i < mid && j < hi) {
				msgpack_cmp_type cmp = key_cmp(contents, content_sz, src[j],
						src[i]);

				if (cmp == MSGPACK_CMP_EQUAL) {
					return true;
				}

				dst[k++] = cmp == MSGPACK_CMP_LESS ? src[j++] : src[i++];
			}

			while (i < mid) {
				dst[k++] = src[i++];
			}

			while (j < hi) {
				dst[k++] = src[j++];
			}
		}

		uint32_t *swap = src;

		src = dst;
		dst = swap;
	}

	return false;
}

// Whether the key at 'off', which ends at 'end', is or holds a NaN. A NaN
// compares equal to any double, so keys with one have no consistent order. The
// key has been sized, so its elements are complete.
static bool
key_has_nan(const uint8_t *contents, uint32_t off, uint32_t end)
{
	msgpack_in mp = { .buf = contents, .buf_sz = end, .offset = off };

	while (mp.offset < end) {
		double d;
		uint32_t count;
		bool ok;

		switch (msgpack_peek_type(&mp)) {
		case MSGPACK_TYPE_DOUBLE:
			ok = msgpack_get_double(&mp, &d);

			if (ok && isnan(d)) {
				return true;
			}
			break;
		case MSGPACK_TYPE_LIST:
			ok = msgpack_get_list_ele_count(&mp, &count);
			break;
		case MSGPACK_TYPE_MAP:
			ok = msgpack_get_map_ele_count(&mp, &count);
			break;
		default:
			ok = msgpack_sz(&mp) != 0;
			break;
		}

		// Can't happen on a sized key. The pairwise check takes any key.
		if (! ok) {
			return true;
		}
	}

	return false;
}

// Compares each of the n_nan keys in 'nan' with the ones after it and with the
// n_lists keys in 'lists'. Stops after DUP_KEY_MAX_PAIRS comparisons or
// DUP_KEY_MAX_BYTES bytes of keys read, and sets *unchecked.
static bool
nan_keys_find_dup(const uint8_t *contents, uint32_t content_sz,
		const uint32_t *nan, uint32_t n_nan, const uint32_t *lists,
		uint32_t n_lists, bool *unchecked)
{
	uint32_t n_pairs = 0;
	uint64_t n_bytes = 0;

	for (uint32_t i = 0; i < n_nan; i++) {
		for (uint64_t j = i + 1; j < (uint64_t)n_nan + n_lists; j++) {
			if (n_pairs++ == DUP_KEY_MAX_PAIRS ||
					n_bytes >= DUP_KEY_MAX_BYTES) {
				*unchecked = true;
				return false;
			}

			uint32_t other = j < n_nan ? nan[j] : lists[j - n_nan];
			const msgpack_in ma = { .buf = contents, .buf_sz = content_sz,
					.offset = nan[i] };
			const msgpack_in mb = { .buf = contents, .buf_sz = content_sz,
					.offset = other };
			uint32_t read_a;
			uint32_t read_b;

			// Charged what the comparison read, which stops where the keys
			// first differ: long keys that differ early cost little.
			msgpack_cmp_type cmp = msgpack_cmp_read(&ma, &mb, &read_a, &read_b);

			if (cmp == MSGPACK_CMP_EQUAL) {
				return true;
			}

			n_bytes += (uint64_t)read_a + read_b;
		}
	}

	return false;
}

// Return true if two keys are equal. From DUP_KEY_SORT_MIN keys up, sorts the
// keys, which msgpack_cmp() orders totally, except for those with a NaN. A NaN
// equals any double, so it's a duplicate of any other double key. A list or map
// with a NaN inside can only equal another list or map, and is compared with
// each, up to DUP_KEY_MAX_PAIRS comparisons or DUP_KEY_MAX_BYTES bytes of keys
// read; past either, or without memory for the keys, sets *unchecked.
// Wildcards, which compare equal to anything, never get here: they are
// non-storage, which the caller rules out first. The contents have already been
// parsed, so every element is complete.
static bool
cdt_map_dup_key_check(uint32_t ele_count, const uint8_t *contents,
		uint32_t content_sz, bool *unchecked)
{
	if (ele_count < DUP_KEY_SORT_MIN) {
		return dup_key_check_pairs(ele_count, contents, content_sz);
	}

	// A key and its value take at least 2 bytes, whatever the header claims.
	uint32_t max_keys = content_sz / 2 < ele_count ? content_sz / 2 : ele_count;
	// The keys to sort, the sort's scratch, the lists and maps among them, and
	// the lists and maps with a NaN.
	uint32_t *keys = cf_malloc(4 * (size_t)max_keys * sizeof(uint32_t));

	if (keys == NULL) {
		*unchecked = true;
		return false;
	}

	uint32_t *tmp = keys + max_keys;
	uint32_t *lists = tmp + max_keys;
	uint32_t *nan = lists + max_keys;
	uint32_t n_keys = 0;
	uint32_t n_lists = 0;
	uint32_t n_nan = 0;
	uint32_t n_doubles = 0;
	bool nan_double = false;
	msgpack_in mp = {
			.buf = contents,
			.buf_sz = content_sz
	};

	for (uint32_t i = 0; i < max_keys && mp.offset < content_sz; i++) {
		uint32_t off = mp.offset;
		msgpack_type type = msgpack_peek_type(&mp);

		if (msgpack_sz(&mp) == 0) {
			break;
		}

		switch (type) {
		case MSGPACK_TYPE_DOUBLE:
			n_doubles++;

			if (key_has_nan(contents, off, mp.offset)) {
				nan_double = true;
			}
			else {
				keys[n_keys++] = off;
			}
			break;
		case MSGPACK_TYPE_LIST:
		case MSGPACK_TYPE_MAP:
			if (key_has_nan(contents, off, mp.offset)) {
				nan[n_nan++] = off;
			}
			else {
				lists[n_lists++] = off;
				keys[n_keys++] = off;
			}
			break;
		default:
			keys[n_keys++] = off;
			break;
		}

		// The value.
		if (msgpack_sz(&mp) == 0) {
			break;
		}
	}

	bool dup = (nan_double && n_doubles > 1) ||
			key_sort_find_dup(contents, content_sz, keys, tmp, n_keys) ||
			nan_keys_find_dup(contents, content_sz, nan, n_nan, lists, n_lists,
					unchecked);

	cf_free(keys);

	return dup;
}

// Return true for need fix.
static bool
cdt_map_need_fix(const uint8_t *buf, uint32_t sz, cdt_fix *cf, cdt_stats *st)
{
	msgpack_in mp = {
			.buf = buf,
			.buf_sz = sz
	};

	uint32_t ele_count;

	// Each pair takes at least 2 bytes. A larger count is corrupt, and the
	// doubled counts below would wrap at 2^31 pairs.
	if (! msgpack_get_map_ele_count(&mp, &ele_count) ||
			ele_count > (sz - mp.offset) / 2) {
		cf->need_log = true;
		atomic_incr(&st->cannot_fix);
		atomic_incr(&st->cf_corrupt);
		return false;
	}

	if (ele_count == 0) { // empty
		cf->ele_count = ele_count;
		cf->contents = mp.buf + mp.offset;
		cf->content_sz = 0;
		return cdt_check_sz(&mp, sz, cf, st);
	}

	msgpack_ext ext;

	if (msgpack_peek_is_ext(&mp)) {
		if (! msgpack_get_ext(&mp, &ext) || msgpack_sz(&mp) == 0) {
			cf->need_log = true;
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
			return false; // corrupted ext
		}
	}
	else { // not ordered
		cf->ele_count = ele_count;
		cf->contents = mp.buf + mp.offset;

		if (msgpack_sz_rep(&mp, 2 * ele_count) == 0 || mp.has_nonstorage) {
			cdt_check_set_cannotfix(&mp, cf, st);
			return false;
		}

		cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);

		if (cdt_map_dup_key_check(ele_count, cf->contents, cf->content_sz,
				&cf->dup_unchecked)) {
			cf->need_log = true;
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_dupkey);
			return false;
		}

		return cdt_check_sz(&mp, sz, cf, st);
	}

	cf->ele_count = ele_count - 1;
	cf->contents = mp.buf + mp.offset;

	if (cf->ele_count == 0) {
		cf->content_sz = 0;
		return cdt_check_sz(&mp, sz, cf, st);
	}

	msgpack_in mp_prev = mp;

	if (msgpack_sz_rep(&mp, 1) == 0 || mp.has_nonstorage) {
		cdt_check_set_cannotfix(&mp, cf, st);
		return false;
	}

	if (msgpack_sz_rep(&mp, 1) == 0 || mp.has_nonstorage) {
		cdt_check_set_cannotfix(&mp, cf, st);
		return false;
	}

	for (uint32_t i = 1; i < ele_count - 1; i++) {
		msgpack_cmp_type cmp = msgpack_cmp(&mp_prev, &mp);

		if (msgpack_sz(&mp_prev) == 0 || msgpack_sz(&mp) == 0 ||
				mp.has_nonstorage) {
			cdt_check_set_cannotfix(&mp, cf, st);
			return false;
		}

		if (cmp != MSGPACK_CMP_LESS) {
			if (mp.has_nonstorage || (ele_count - i - 2 != 0 &&
					(msgpack_sz_rep(&mp, 2 * (ele_count - i - 2)) == 0 ||
							mp.has_nonstorage))) {
				cdt_check_set_cannotfix(&mp, cf, st);
				return false;
			}

			cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);
			cf->nf_map_order = true;

			if (mp.offset <= sz) {
				if (cdt_map_dup_key_check(cf->ele_count, cf->contents,
						cf->content_sz, &cf->dup_unchecked)) {
					cf->need_log = true;
					atomic_incr(&st->cannot_fix);
					atomic_incr(&st->cf_dupkey);
					return false;
				}

				atomic_incr(&st->need_fix);
				atomic_incr(&st->nf_order);

				if (mp.offset != sz) {
					atomic_incr(&st->nf_padding);
					cf->nf_padding = sz - mp.offset;
				}

				return true; // fix order and maybe padding
			}

			cf->need_log = true;
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
			return false;
		}
	}

	cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);
	return cdt_check_sz(&mp, sz, cf, st);
}

// Return true for need fix.
static bool
cdt_list_need_fix(const uint8_t *buf, uint32_t sz, cdt_fix *cf, cdt_stats *st)
{
	msgpack_in mp = {
			.buf = buf,
			.buf_sz = sz
	};

	uint32_t ele_count;

	if (! msgpack_get_list_ele_count(&mp, &ele_count)) {
		cf->need_log = true;
		atomic_incr(&st->cannot_fix);
		atomic_incr(&st->cf_corrupt);
		return false;
	}

	if (ele_count == 0) { // empty
		cf->ele_count = ele_count;
		cf->contents = mp.buf + mp.offset;
		cf->content_sz = 0;
		return cdt_check_sz(&mp, sz, cf, st);
	}

	msgpack_ext ext;

	if (msgpack_peek_is_ext(&mp)) {
		if (! msgpack_get_ext(&mp, &ext)) {
			cf->need_log = true;
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
			return false; // corrupted ext
		}
	}
	else { // not ordered
		cf->ele_count = ele_count;
		cf->contents = mp.buf + mp.offset;

		if (msgpack_sz_rep(&mp, ele_count) == 0 || mp.has_nonstorage) {
			cdt_check_set_cannotfix(&mp, cf, st);
			return false;
		}

		cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);

		return cdt_check_sz(&mp, sz, cf, st);
	}

	cf->ele_count = ele_count - 1;
	cf->contents = mp.buf + mp.offset;

	if (cf->ele_count == 0) {
		cf->content_sz = 0;
		return cdt_check_sz(&mp, sz, cf, st);
	}

	msgpack_in mp_prev = mp;

	if (msgpack_sz_rep(&mp, 1) == 0 || mp.has_nonstorage) {
		cdt_check_set_cannotfix(&mp, cf, st);
		return false;
	}

	for (uint32_t i = 1; i < ele_count - 1; i++) {
		msgpack_cmp_type cmp = msgpack_cmp(&mp_prev, &mp);

		// The elements after the first are parsed only here, so a failed
		// compare is the first sign of corrupt data, as a failed msgpack_sz()
		// is on the map path.
		if (cmp == MSGPACK_CMP_ERROR) {
			cdt_check_set_cannotfix(&mp, cf, st);
			return false;
		}

		if (cmp != MSGPACK_CMP_LESS && cmp != MSGPACK_CMP_EQUAL) {
			if (mp.has_nonstorage || (ele_count - i - 2 != 0 &&
					(msgpack_sz_rep(&mp, ele_count - i - 2) == 0 ||
							mp.has_nonstorage))) {
				cdt_check_set_cannotfix(&mp, cf, st);
				return false;
			}

			cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);
			cf->nf_list_order = true;

			if (mp.offset <= sz) {
				atomic_incr(&st->need_fix);
				atomic_incr(&st->nf_order);

				if (mp.offset != sz) {
					atomic_incr(&st->nf_padding);
					cf->nf_padding = sz - mp.offset;
				}

				return true; // fix order and maybe padding
			}

			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
			return false;
		}
	}

	if (mp.has_nonstorage) {
		cf->need_log = true;
		atomic_incr(&st->cannot_fix);
		atomic_incr(&st->cf_nonstorage);
		return false;
	}

	cf->content_sz = (uint32_t)(mp.buf + mp.offset - cf->contents);

	return cdt_check_sz(&mp, sz, cf, st);
}

// Return true to need fix.
bool
cdt_need_fix(const uint8_t *buf, uint32_t sz, cdt_fix *cf, backup_config *bc)
{
	bool need_fix;
	cdt_stats *total;

	switch (msgpack_buf_peek_list_map(buf, sz)) {
	case MSGPACK_TYPE_LIST:
		need_fix = cdt_list_need_fix(buf, sz, cf, &cf->st);
		total = &bc->cdt_list;
		break;
	case MSGPACK_TYPE_MAP:
		need_fix = cdt_map_need_fix(buf, sz, cf, &cf->st);
		total = &bc->cdt_map;
		break;
	default:
		return false;
	}

	cdt_stats_add(total, &cf->st);

	if (cf->dup_unchecked) {
		atomic_incr(&bc->cdt_dup_unchecked);
	}

	return need_fix;
}
