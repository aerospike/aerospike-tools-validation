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
	bool too_deep; // a list/map is nested deeper than the server accepts
	record_report *report;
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

// Writes a list fix's operations on one bin, unless the record changed or was
// deleted since it was read, and keeps its TTL. Destroys 'ops'. On success,
// the record's generation is the written one, for the next fix.
static as_status
write_list_fix(aerospike *as, as_record *rec, as_operations *ops,
		cdt_stats *stat, as_error *error)
{
	as_policy_operate policy = as->config.policies.operate;

	policy.gen = AS_POLICY_GEN_EQ;
	policy.exists = AS_POLICY_EXISTS_UPDATE;
	ops->gen = rec->gen;
	ops->ttl = AS_RECORD_NO_CHANGE_TTL;

	// Results go to their own record: passing the scanned record would replace
	// its bins with the operation's results before it is written out.
	as_record *op_rec = NULL;
	as_status status = aerospike_key_operate(as, error, &policy, &rec->key,
			ops, &op_rec);

	if (status == AEROSPIKE_OK) {
		if (op_rec != NULL) {
			rec->gen = op_rec->gen;
		}

		atomic_incr(&stat->fixed);
	}
	else {
		atomic_incr(&stat->nf_failed);

		const as_digest *d = as_key_digest(&rec->key);
		char dig[28 + 1] = "?";

		if (d != NULL) {
			cf_b64_encode(d->value, sizeof(as_digest_value), dig);
			dig[cf_b64_encoded_len(sizeof(as_digest_value))] = 0;
		}

		if (status != AEROSPIKE_ERR_RECORD_GENERATION &&
				status != AEROSPIKE_ERR_RECORD_NOT_FOUND) {
			err("Record %s: list fix failed: %d - %s", dig, error->code,
					error->message);
		}
		else if (verbose) {
			ver("Record %s: updated or deleted since it was read, list fix not "
					"applied", dig);
		}
	}

	as_record_destroy(op_rec);
	as_operations_destroy(ops);

	return status;
}

// Fixes an ordered list's order, duplicates and padding, writing only its bin.
// Returns the status of the write, and on a failure, sets 'error'.
static as_status
cdt_fix_list(aerospike *as, as_record *rec, as_bin *bin, cdt_fix *cf,
		cdt_stats *stat, as_error *error)
{
	as_operations ops;

	if (! cf->nf_list_order && cf->nf_padding != 0) { // fix padding only
		as_bytes *b = (as_bytes *)bin->valuep;
		as_bytes *value = as_bytes_new_wrap(as_bytes_get(b),
				as_bytes_size(b) - cf->nf_padding, false);

		as_bytes_set_type(value, as_bytes_get_type(b));
		as_operations_init(&ops, 1);
		as_operations_add_write(&ops, bin->name, (as_bin_value *)value);

		as_status status = write_list_fix(as, rec, &ops, stat, error);

		if (status == AEROSPIKE_OK) {
			as_bytes_truncate(b, cf->nf_padding);
		}

		return status;
	}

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
		return as_error_update(error, AEROSPIKE_ERR_CLIENT,
				"could not build the list operation");
	}

	return write_list_fix(as, rec, &ops, stat, error);
}

static void
check_vector_bin(as_bin *bin, backup_config *bc, record_state *rs)
{
	as_bytes *b = (as_bytes *)bin->valuep;
	vector_result vr = vector_check(as_bytes_get(b), as_bytes_size(b));

	atomic_incr(&bc->vector.bins);
	atomic_incr(&bc->vector.results[vr]);

	if (vr != VECTOR_OK) {
		vector_finding vf = { .bin = bin, .kinds = CDT_WALK_VECTOR };
		finding *f = report_add(rs->report, bin, LABEL_MALFORMED_VECTOR, true);

		if (f != NULL) {
			f->rule = vr;
		}

		as_vector_append(&rs->findings, &vf);
	}
}

// A bin of particle type 7 to 12: a language-specific blob.
static void
check_lang_bin(as_bin *bin, backup_config *bc, record_state *rs)
{
	lang_blob lang = lang_blob_of(as_bytes_get_type((as_bytes *)bin->valuep));
	finding *f = report_add(rs->report, bin, LABEL_LANG_BLOB, true);
	vector_finding vf = { .bin = bin, .kinds = CDT_WALK_LANG };

	atomic_incr(&bc->lang.bins);
	atomic_incr(&bc->lang.results[lang]);

	if (f != NULL) {
		f->lang = lang;
	}

	as_vector_append(&rs->findings, &vf);
}

// Sets the result of the list fix on the bin's Order and Padding findings that
// it covers and that have no result yet.
static void
set_list_fix(record_report *rr, const as_bin *bin, fix_result fix,
		const char *reason)
{
	static const finding_label labels[] = { LABEL_ORDER, LABEL_PADDING };

	for (uint32_t i = 0; i < sizeof(labels) / sizeof(labels[0]); i++) {
		finding *f = report_find(rr, bin, labels[i]);

		// The summary counts the bin's outcome, so the report records it, on a
		// map's Order and Padding too, which no fix option covers.
		if (f != NULL && f->fix == FIX_NONE) {
			report_set_fix(f, fix, reason);
		}
	}
}

static void
check_cdt_bin(as_bin *bin, backup_config *bc, uint32_t *deepest,
		record_state *rs)
{
	as_bytes *b = (as_bytes *)bin->valuep;
	uint8_t *buf = as_bytes_get(b);
	uint32_t buf_sz = as_bytes_size(b);
	record_report *rr = rs->report;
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
		report_add(rr, bin, LABEL_CORRUPTED, false);
		return;
	}

	bool is_list = st == &bc->cdt_list;

	atomic_incr(&st->count);

	cdt_walk_result wr;

	cdt_walk(buf, buf_sz, bc->cdt_max_depth, bc->check_map_keys, &wr);

	uint32_t walk_flags = wr.flags;

	// The client's node threads can share *deepest.
	atomic_max(deepest, wr.depth);

	if ((walk_flags & CDT_WALK_OVER) != 0) {
		atomic_incr(&bc->cdt_depth_over);
		rs->too_deep = true;
		report_add(rr, bin, LABEL_DEPTH_OVER, false);
	}
	else if ((walk_flags & CDT_WALK_EMPTY_OVER) != 0) {
		atomic_incr(&bc->cdt_depth_over_strict);
		report_add(rr, bin, LABEL_DEPTH_EMPTY_OVER, false);
	}

	if ((walk_flags & CDT_WALK_INVALID_KEY) != 0) {
		atomic_incr(&st->cf_invalidkey);
		report_add(rr, bin, LABEL_INVALID_KEYS, false);
	}

	bool walk_only = bc->cdt_depth_only || bc->vector_only;
	bool walk_corrupt = (walk_flags & CDT_WALK_CORRUPT) != 0;

	if (walk_corrupt && walk_only) {
		atomic_incr(&st->cannot_fix);
		atomic_incr(&st->cf_corrupt);
		report_add(rr, bin, LABEL_CORRUPTED, false);
	}

	vector_finding vf = { .bin = bin, .walk_flags = walk_flags,
			.other_finding = (walk_flags &
					(CDT_WALK_INVALID_KEY | CDT_WALK_EMPTY_OVER)) != 0 };
	bool has_vector = (walk_flags & CDT_WALK_VECTOR) != 0;
	uint32_t fixable = cdt_walk_fixable(walk_flags);

	if (has_vector) {
		vf.kinds |= CDT_WALK_VECTOR;
		atomic_incr(&bc->vector.cdt_bins);
		report_add(rr, bin, LABEL_CDT_VECTOR,
				(fixable & CDT_WALK_VECTOR) != 0);
	}

	if (walk_only) {
		if (has_vector) {
			as_vector_append(&rs->findings, &vf);
		}

		return;
	}

	// The depth-only and vector-only modes skip language blobs.
	if ((walk_flags & CDT_WALK_LANG) != 0) {
		vf.kinds |= CDT_WALK_LANG;
		atomic_incr(&bc->lang.cdt_bins);
		report_add(rr, bin, LABEL_CDT_LANG, (fixable & CDT_WALK_LANG) != 0);
	}

	cdt_fix cf = { NULL };
	bool need_fix = cdt_need_fix(buf, buf_sz, &cf, bc);

	// The list fix covers lists only.
	if (cf.st.nf_order != 0) {
		report_add(rr, bin, LABEL_ORDER, is_list);
	}

	if (cf.st.nf_padding != 0) {
		report_add(rr, bin, LABEL_PADDING, is_list);
	}

	if (cf.st.cf_dupkey != 0) {
		report_add(rr, bin, LABEL_DUP_KEYS, false);
	}

	if (cf.st.cf_nonstorage != 0) {
		report_add(rr, bin, LABEL_NON_STORAGE, false);
	}

	// A bin has one unfixable reason. The walk's damage counts only when the
	// check found no reason of its own.
	if (cf.st.cf_corrupt != 0 || (walk_corrupt && cf.st.cannot_fix == 0)) {
		if (cf.st.cf_corrupt == 0) {
			atomic_incr(&st->cannot_fix);
			atomic_incr(&st->cf_corrupt);
		}

		report_add(rr, bin, LABEL_CORRUPTED, false);
	}

	if (vf.kinds != 0) {
		// Padding isn't one: the fix writes only the value.
		vf.other_finding = vf.other_finding || cf.nf_list_order ||
				cf.nf_map_order || (cf.need_log && ! need_fix);
		as_vector_append(&rs->findings, &vf);
	}

	if (! need_fix || ! bc->cdt_fix) {
		return;
	}

	// A rewrite would carry the invalid key or the damage along.
	if ((walk_flags & (CDT_WALK_INVALID_KEY | CDT_WALK_CORRUPT)) != 0) {
		atomic_incr(&st->fix_skipped);
		set_list_fix(rr, bin, FIX_SKIPPED, walk_corrupt ?
				"bin is corrupted" : "bin has an invalid map key");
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

// Sets the result of the vector and language blob fixes, of the kinds in
// 'enabled', on each finding of those kinds. vector_fix_record() counts the
// findings it can't fix as failed, so the report says so too.
static void
report_vector_fix(record_report *rr, const as_vector *findings, uint32_t enabled)
{
	static const struct {
		uint32_t kind;
		finding_label bin_label;
		finding_label cdt_label;
	} kinds[] = {
		{ CDT_WALK_VECTOR, LABEL_MALFORMED_VECTOR, LABEL_CDT_VECTOR },
		{ CDT_WALK_LANG, LABEL_LANG_BLOB, LABEL_CDT_LANG }
	};

	for (uint32_t i = 0; i < findings->size; i++) {
		const vector_finding *vf = as_vector_get((as_vector *)findings, i);

		for (uint32_t k = 0; k < sizeof(kinds) / sizeof(kinds[0]); k++) {
			if ((vf->kinds & enabled & kinds[k].kind) == 0) {
				continue;
			}

			finding *f = report_find(rr, vf->bin, kinds[k].bin_label);

			if (f == NULL) {
				f = report_find(rr, vf->bin, kinds[k].cdt_label);
			}

			if (f == NULL) {
				continue;
			}

			if ((vf->fixed_kinds & kinds[k].kind) != 0) {
				report_set_fix(f, FIX_FIXED, NULL);
				continue;
			}

			char reason[REPORT_REASON_SZ];

			if (! f->fixable) {
				snprintf(reason, sizeof(reason), "the bytes are a map key or in "
						"an ordered list, or the bin is nested too deep or "
						"corrupted");
			}
			else if (vf->status != AEROSPIKE_OK) {
				report_status_reason(vf->status, vf->error, reason,
						sizeof(reason));
			}
			else {
				snprintf(reason, sizeof(reason), "the bytes could not be retyped");
			}

			report_set_fix(f, FIX_FAILED, reason);
		}
	}
}

// Whether a list fix runs while another bin of the record holds vector
// findings. An order fix does. A padding fix waits for the vector fix.
static bool
runs_beside_vectors(const list_fix *lf)
{
	return lf->cf.nf_list_order;
}

// Runs the vector fix, then the list fixes, each of which writes only its own
// bin. Sets each fix's result in the report.
static void
fix_record(aerospike *as, as_record *rec, backup_config *bc, record_state *rs)
{
	vector_fix_outcome vo = VECTOR_FIX_DONE;
	uint32_t enabled = (bc->vector_fix ? CDT_WALK_VECTOR : 0) |
			(bc->lang_fix ? CDT_WALK_LANG : 0);
	uint32_t present = 0;

	for (uint32_t i = 0; i < rs->findings.size; i++) {
		present |= ((vector_finding *)as_vector_get(&rs->findings, i))->kinds;
	}

	if ((present & enabled) != 0) {
		vo = vector_fix_record(as, rec, &rs->findings, bc->cdt_max_depth,
				enabled, &bc->vector, &bc->lang);
		report_vector_fix(rs->report, &rs->findings, enabled);
	}
	else if ((present & CDT_WALK_VECTOR) != 0) {
		vo = VECTOR_FIX_LEFT;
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
			set_list_fix(rs->report, lf->bin, FIX_FIXED, NULL);
			continue;
		}

		if (rs->too_deep) {
			atomic_incr(&bc->cdt_fix_skipped_depth);
			atomic_incr(lf->type == AS_BYTES_LIST ?
					&bc->cdt_list.fix_skipped : &bc->cdt_map.fix_skipped);
			set_list_fix(rs->report, lf->bin, FIX_SKIPPED,
					"record has a bin nested too deep");
			continue;
		}

		if (lf->type != AS_BYTES_LIST) {
			continue;
		}

		// While vector findings are left, only an order fix of a list that
		// holds no vector bytes runs: servers refuse, or store again, the
		// vector bytes of the list being written.
		// Language blobs left don't count: servers accept them. After the
		// vector or language blob write failed for another reason, none
		// runs: the record may have changed since it was read.
		bool holds_vectors = vf != NULL && (vf->kinds & CDT_WALK_VECTOR) != 0;

		if (vo == VECTOR_FIX_UNKNOWN || (vo == VECTOR_FIX_LEFT &&
				(holds_vectors || ! runs_beside_vectors(lf)))) {
			atomic_incr(&bc->cdt_fix_skipped_vector);
			atomic_incr(&bc->cdt_list.fix_skipped);
			set_list_fix(rs->report, lf->bin, FIX_SKIPPED,
					vo == VECTOR_FIX_UNKNOWN ?
					"the record's vector or language blob fix failed" :
					"vector findings left in the record");
			continue;
		}

		// After a vector fix, rec holds the fixed values and the new
		// generation.
		as_error error;
		as_status status = cdt_fix_list(as, rec, lf->bin, &lf->cf,
				&bc->cdt_list, &error);

		if (status == AEROSPIKE_OK) {
			set_list_fix(rs->report, lf->bin, FIX_FIXED, NULL);
		}
		else {
			char reason[REPORT_REASON_SZ];

			report_status_reason(status, error.message, reason, sizeof(reason));
			set_list_fix(rs->report, lf->bin, FIX_FAILED, reason);
		}
	}
}


//==========================================================
// Public API.
//

bool
record_check(aerospike *as, as_record *rec, backup_config *bc,
		uint32_t *deepest, record_report *rr)
{
	record_state rs = { .report = rr };

	rr->gen = rec->gen;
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
		case AS_BYTES_JAVA:
		case AS_BYTES_CSHARP:
		case AS_BYTES_PYTHON:
		case AS_BYTES_RUBY:
		case AS_BYTES_PHP:
		case AS_BYTES_ERLANG:
			// The depth-only and vector-only modes skip language blobs.
			if (! bc->cdt_depth_only && ! bc->vector_only) {
				check_lang_bin(bin, bc, &rs);
			}
			break;
		default:
			break;
		}
	}

	// The data field holds the bytes as read, so copy them before any fix.
	if (bc->include_bin_data) {
		report_copy_data(rr);
	}

	fix_record(as, rec, bc, &rs);

	as_vector_destroy(&rs.findings);
	as_vector_destroy(&rs.list_fixes);

	return rr->n_bins != 0;
}
