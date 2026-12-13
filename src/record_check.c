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

#include <record_check.h>

#include <aerospike/as_msgpack.h>

#include <cdt_check.h>
#include <cdt_walk.h>
#include <utils.h>
#include <vector_check.h>
#include <vector_fix.h>

#include "msgpack_in.h"


//==========================================================
// Typedefs & constants.
//

// A list/map bin that needs the list fix, held until every bin is checked.
typedef struct list_fix_s {
	as_bin *bin;
	as_bytes_type type;
	cdt_fix cf;
} list_fix;

// The per-record state of the checks.
typedef struct record_state_s {
	bool need_log;
	bool too_deep; // a list/map is nested deeper than the server accepts
	as_vector findings; // vector_finding
	as_vector list_fixes; // list_fix
} record_state;


//==========================================================
// Forward declarations.
//

extern bool as_cdt_add_packed(as_packer* pk, as_operations* ops, const as_bin_name name, as_operator op_type);


//==========================================================
// Local helpers.
//

static void
cdt_fix_list(aerospike *as, as_record *rec, as_bin *bin, cdt_fix *cf,
		cdt_stats *stat)
{
	if (! cf->nf_list_order && cf->nf_padding != 0) { // fix padding only
		as_error error;
		as_bytes *b = (as_bytes *)bin->valuep;

		as_bytes_truncate(b, cf->nf_padding);

		if (aerospike_key_put(as, &error, NULL, &rec->key, rec) !=
				AEROSPIKE_OK) {
			err("aerospike_key_put() returned %d - %s", error.code, error.message);
			atomic_incr(&stat->nf_failed);
			return;
		}

		atomic_incr(&stat->fixed);
		return;
	}

	as_operations ops;
	as_operations_init(&ops, 2);

	as_operations_add_list_clear(&ops, bin->name);

	uint32_t new_buf_sz =
			as_pack_list_header_get_size(4) + // OP list hdr
			1 + // append items OP code
			as_pack_list_header_get_size(cf->ele_count) + // value_list hdr
			cf->content_sz + // value_list contents
			1 + // create flags
			1; // modify flags

	// add list append items
	as_packer pk = {
			.buffer = cf_malloc(new_buf_sz),
			.capacity = new_buf_sz
	};

	as_pack_list_header(&pk, 4);
	as_pack_uint64(&pk, 2); // list append items OP code

	as_pack_list_header(&pk, cf->ele_count);
	memcpy(pk.buffer + pk.offset, cf->contents, cf->content_sz);
	pk.offset += cf->content_sz;

	as_pack_uint64(&pk, AS_LIST_ORDERED); // create flags
	as_pack_uint64(&pk, AS_LIST_WRITE_ADD_UNIQUE | AS_LIST_WRITE_NO_FAIL |
			AS_LIST_WRITE_PARTIAL); // modify flags

	// The operation takes the buffer, and as_cdt_add_packed() frees it if it
	// fails.
	if (! as_cdt_add_packed(&pk, &ops, bin->name, AS_OPERATOR_CDT_MODIFY)) {
		err("as_cdt_add_packed() failed");
		as_operations_destroy(&ops);
		atomic_incr(&stat->nf_failed);
		return;
	}

	as_error error;
	as_record *op_rec = NULL;

	// Results go to their own record: passing the scanned record would replace
	// its bins with the operation's results before it is written out.
	if (aerospike_key_operate(as, &error, NULL, &rec->key, &ops, &op_rec) !=
			AEROSPIKE_OK) {
		err("as_testlist_op() returned %d - %s", error.code, error.message);
		as_operations_destroy(&ops);
		atomic_incr(&stat->nf_failed);
		return;
	}

	as_record_destroy(op_rec);
	as_operations_destroy(&ops);
	atomic_incr(&stat->fixed);
}

static void
check_vector_bin(as_bin *bin, backup_config *bc, record_state *rs)
{
	as_bytes *b = (as_bytes *)bin->valuep;
	vector_result vr = vector_check(as_bytes_get(b), as_bytes_size(b));

	atomic_incr(&bc->vector.bins);
	atomic_incr(&bc->vector.results[vr]);

	if (vr != VECTOR_OK) {
		vector_finding vf = { .bin = bin };

		as_vector_append(&rs->findings, &vf);
		rs->need_log = true;
	}
}

static void
check_cdt_bin(as_bin *bin, backup_config *bc, uint32_t *deepest,
		record_state *rs)
{
	as_bytes *b = (as_bytes *)bin->valuep;
	uint8_t *buf = as_bytes_get(b);
	uint32_t buf_sz = as_bytes_size(b);
	cdt_stats *st;

	switch (msgpack_buf_peek_list_map(buf, buf_sz)) {
	case MSGPACK_TYPE_LIST:
		st = &bc->cdt_list;
		break;
	case MSGPACK_TYPE_MAP:
		st = &bc->cdt_map;
		break;
	default:
		// A list or map bin that holds neither, or nothing: it's corrupt, and
		// its particle type picks the counts.
		st = as_bytes_get_type(b) == AS_BYTES_LIST ?
				&bc->cdt_list : &bc->cdt_map;
		atomic_incr(&st->count);
		atomic_incr(&st->cannot_fix);
		atomic_incr(&st->cf_corrupt);
		rs->need_log = true;
		return;
	}

	atomic_incr(&st->count);

	cdt_walk_result wr;

	cdt_walk(buf, buf_sz, bc->cdt_max_depth, bc->check_map_keys, &wr);

	uint32_t walk_flags = wr.flags;

	if (wr.depth > *deepest) {
		*deepest = wr.depth;
	}

	if ((walk_flags & CDT_WALK_OVER) != 0) {
		atomic_incr(&bc->cdt_depth_over);
		rs->too_deep = true;
		rs->need_log = true;
	}
	else if ((walk_flags & CDT_WALK_EMPTY_OVER) != 0) {
		atomic_incr(&bc->cdt_depth_over_strict);
		rs->need_log = true;
	}

	if ((walk_flags & CDT_WALK_INVALID_KEY) != 0) {
		atomic_incr(&st->cf_invalidkey);
		rs->need_log = true;
	}

	bool walk_only = bc->cdt_depth_only || bc->vector_only;

	if ((walk_flags & CDT_WALK_CORRUPT) != 0) {
		rs->need_log = true;

		if (walk_only) {
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
		}
	}

	vector_finding vf = { .bin = bin, .walk_flags = walk_flags,
			.other_finding = (walk_flags &
					(CDT_WALK_INVALID_KEY | CDT_WALK_EMPTY_OVER)) != 0 };
	bool has_vector = (walk_flags & CDT_WALK_VECTOR) != 0;

	if (has_vector) {
		atomic_incr(&bc->vector.cdt_bins);
		rs->need_log = true;
	}

	if (walk_only) {
		if (has_vector) {
			as_vector_append(&rs->findings, &vf);
		}

		return;
	}

	cdt_fix cf = { NULL };
	bool need_fix = cdt_need_fix(buf, buf_sz, &cf, bc);

	if (cf.need_log) {
		rs->need_log = true;
	}

	if (has_vector) {
		// Padding isn't one: the vector fix writes only the value.
		vf.other_finding = vf.other_finding || cf.nf_list_order ||
				cf.nf_map_order || (cf.need_log && ! need_fix);
		as_vector_append(&rs->findings, &vf);
	}

	if (! need_fix) {
		return;
	}

	rs->need_log = true;

	// A rewrite would carry the invalid key or the damage along.
	if (! bc->cdt_fix ||
			(walk_flags & (CDT_WALK_INVALID_KEY | CDT_WALK_CORRUPT)) != 0) {
		return;
	}

	list_fix lf = { .bin = bin, .type = as_bytes_get_type(b), .cf = cf };

	as_vector_append(&rs->list_fixes, &lf);
}

static const vector_finding *
find_finding(const as_vector *findings, const as_bin *bin)
{
	for (uint32_t i = 0; i < findings->size; i++) {
		const vector_finding *vf = as_vector_get((as_vector *)findings, i);

		if (vf->bin == bin) {
			return vf;
		}
	}

	return NULL;
}

// A list fix that writes its own bin only, not the whole record. A server
// checks only the values it is sent, so another bin's vector findings don't
// stop it.
static inline bool
single_bin_fix(const list_fix *lf)
{
	return lf->cf.nf_list_order;
}

// Runs the vector fix, then the list fixes. A list fix's whole-record write
// is refused by server 8.2.1 while the record holds vector findings, and
// earlier servers would store the findings again.
static void
fix_record(aerospike *as, as_record *rec, backup_config *bc, record_state *rs)
{
	vector_fix_outcome vo = VECTOR_FIX_DONE;

	if (rs->findings.size != 0) {
		vo = bc->vector_fix ? vector_fix_record(as, rec, &rs->findings,
				bc->cdt_max_depth, &bc->vector) : VECTOR_FIX_LEFT;
	}

	for (uint32_t i = 0; i < rs->list_fixes.size; i++) {
		list_fix *lf = as_vector_get(&rs->list_fixes, i);
		const vector_finding *vf = find_finding(&rs->findings, lf->bin);

		// The vector fix wrote only the value, which dropped the padding.
		// That was all a written list needed, since a list it could fix is
		// not in an ordered list. A map may also need its order fixed.
		if (vf != NULL && vf->written && ! lf->cf.nf_map_order) {
			atomic_incr(lf->type == AS_BYTES_LIST ?
					&bc->cdt_list.fixed : &bc->cdt_map.fixed);
			continue;
		}

		if (rs->too_deep) {
			atomic_incr(&bc->cdt_fix_skipped_depth);
			continue;
		}

		if (lf->type != AS_BYTES_LIST) {
			continue;
		}

		// While vector findings are left, only an order fix of a list that
		// holds no vector bytes runs, since it writes that bin alone. After
		// a write failed for another reason, none runs: the record may have
		// changed since it was read.
		if (vo == VECTOR_FIX_UNKNOWN || (vo == VECTOR_FIX_LEFT &&
				(vf != NULL || ! single_bin_fix(lf)))) {
			atomic_incr(&bc->cdt_fix_skipped_vector);
			continue;
		}

		// After a vector fix, rec holds the fixed values. The padding fix
		// writes every bin of rec.
		cdt_fix_list(as, rec, lf->bin, &lf->cf, &bc->cdt_list);
	}
}


//==========================================================
// Public API.
//

bool
record_check(aerospike *as, as_record *rec, backup_config *bc,
		uint32_t *deepest)
{
	record_state rs = { 0 };

	as_vector_inita(&rs.findings, sizeof(vector_finding), 4);
	as_vector_inita(&rs.list_fixes, sizeof(list_fix), 4);

	for (int32_t i = 0; i < rec->bins.size; ++i) {
		as_bin *bin = &rec->bins.entries[i];
		as_val *val = (as_val *)bin->valuep;

		if (val->type != AS_BYTES) {
			continue;
		}

		switch (as_bytes_get_type((as_bytes *)val)) {
		case AS_BYTES_VECTOR:
			check_vector_bin(bin, bc, &rs);
			break;
		case AS_BYTES_LIST:
		case AS_BYTES_MAP:
			check_cdt_bin(bin, bc, deepest, &rs);
			break;
		default:
			break;
		}
	}

	fix_record(as, rec, bc, &rs);

	as_vector_destroy(&rs.findings);
	as_vector_destroy(&rs.list_fixes);

	return rs.need_log;
}
