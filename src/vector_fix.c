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

#include <vector_fix.h>

#include <cdt_walk.h>
#include <utils.h>


//==========================================================
// Typedefs & constants.
//

// What the fix writes for one finding.
typedef struct fix_value_s {
	vector_finding *f;
	uint8_t *data; // the scanned bytes, or the patched copy of a list/map
	uint32_t sz; // the bytes to write
	as_bytes_type type; // the type to write them as
	bool is_cdt; // a list/map; data is a copy to free
	uint32_t kinds; // CDT_WALK_VECTOR and CDT_WALK_LANG: what the write fixes
} fix_value;

// The bins each write attempt carries, until one isn't refused. Each round is
// a subset of the one before it.
typedef enum {
	ROUND_ALL,
	ROUND_NO_OTHER, // without lists/maps that hold other findings
	ROUND_SCALAR, // the type-16 and language-blob bins only
	N_ROUNDS
} fix_round;

// The digest as the output file's "+ d" line writes it.
#define DIGEST_STR_SZ (28 + 1)

// Room for the bin names a log line lists.
#define BIN_NAMES_SZ 128


//==========================================================
// Inlines & macros.
//

#define stat_add(_target, _value) \
	__atomic_add_fetch(_target, _value, __ATOMIC_RELAXED)

static inline bool
in_round(const fix_value *v, fix_round round)
{
	switch (round) {
	case ROUND_ALL:
		return true;
	case ROUND_NO_OTHER:
		return ! v->is_cdt || ! v->f->other_finding;
	default:
		return ! v->is_cdt;
	}
}

// A refusal of the values themselves, as opposed to a generation mismatch, a
// missing record or a transport error. Nothing was written, so the write can
// be retried with fewer bins.
static inline bool
refused_values(as_status status)
{
	return status == AEROSPIKE_ERR_SERVER ||
			status == AEROSPIKE_ERR_REQUEST_INVALID;
}


//==========================================================
// Local helpers.
//

static void
digest_str(as_record *rec, char *out)
{
	const as_digest *d = as_key_digest(&rec->key);

	if (d == NULL) {
		out[0] = '?';
		out[1] = 0;
		return;
	}

	cf_b64_encode(d->value, sizeof(as_digest_value), out);
	out[cf_b64_encoded_len(sizeof(as_digest_value))] = 0;
}

// The names of the bins in 'set', comma-separated, cut short if they don't
// fit.
static void
bin_names(fix_value *const *set, uint32_t n, char *out, size_t out_sz)
{
	size_t off = 0;

	out[0] = 0;

	for (uint32_t i = 0; i < n && off < out_sz; i++) {
		int w = snprintf(out + off, out_sz - off, "%s%s", i == 0 ? "" : ", ",
				set[i]->f->bin->name);

		if (w < 0) {
			break;
		}

		off += (size_t)w;
	}
}

static inline bool
is_cdt_type(as_bytes_type type)
{
	return type == AS_BYTES_LIST || type == AS_BYTES_MAP;
}

// Fills vals with what the fix writes for each finding it can fix, for the
// kinds in 'enabled', and sets *n_vals. Returns the number of list/map kinds
// it can't fix.
static uint32_t
prepare_values(as_vector *findings, uint32_t max_depth, uint32_t enabled,
		fix_value *vals, uint32_t *n_vals)
{
	uint32_t n = 0;
	uint32_t n_unfixable = 0;

	for (uint32_t i = 0; i < findings->size; i++) {
		vector_finding *f = as_vector_get(findings, i);
		as_bytes *b = (as_bytes *)f->bin->valuep;
		as_bytes_type type = as_bytes_get_type(b);
		uint32_t want = f->kinds & enabled;

		if (want == 0) {
			continue;
		}

		if (! is_cdt_type(type)) {
			// A blob holding the scanned bytes, wrapped without a copy.
			vals[n++] = (fix_value){ .f = f, .data = as_bytes_get(b),
					.sz = as_bytes_size(b), .type = AS_BYTES_BLOB,
					.kinds = want };
			continue;
		}

		uint32_t kinds = cdt_walk_fixable(f->walk_flags) & want;

		n_unfixable += (uint32_t)__builtin_popcount(want & ~kinds);

		if (kinds == 0) {
			continue;
		}

		uint32_t sz = as_bytes_size(b);
		uint8_t *copy = safe_malloc(sz);
		uint32_t value_sz;

		memcpy(copy, as_bytes_get(b), sz);

		if (! cdt_walk_fix(copy, sz, max_depth, kinds, &value_sz)) {
			cf_free(copy);
			n_unfixable += (uint32_t)__builtin_popcount(kinds);
			continue;
		}

		vals[n++] = (fix_value){ .f = f, .data = copy, .sz = value_sz,
				.type = type, .is_cdt = true, .kinds = kinds };
	}

	*n_vals = n;

	return n_unfixable;
}

// Changes the scanned bin to what was written.
static void
apply_value(const fix_value *v)
{
	as_bytes *b = (as_bytes *)v->f->bin->valuep;

	v->f->written = true;
	v->f->fixed_kinds = v->kinds;

	if (! v->is_cdt) {
		as_bytes_set_type(b, AS_BYTES_BLOB);
		return;
	}

	uint32_t sz = as_bytes_size(b);

	memcpy(as_bytes_get(b), v->data, v->sz);

	if (v->sz < sz) {
		as_bytes_truncate(b, sz - v->sz);
	}
}

static void
set_error(vector_finding *f, as_status status, const char *message)
{
	f->status = status;
	// Cut to fit, as the report's error field is.
	snprintf(f->error, sizeof(f->error), "%.*s", (int)sizeof(f->error) - 1,
			message);
}

// Writes the n values of 'set' in one operation with a generation check. On
// success, changes the scanned record to match, including its generation. A
// refusal is logged with the record's digest and the bins.
static as_status
write_set(aerospike *as, as_record *rec, fix_value *const *set, uint32_t n,
		const char *dig, as_error *error)
{
	as_operations ops;

	as_operations_init(&ops, (uint16_t)n);

	for (uint32_t i = 0; i < n; i++) {
		as_bytes *b = as_bytes_new_wrap(set[i]->data, set[i]->sz, false);

		as_bytes_set_type(b, set[i]->type);
		as_operations_add_write(&ops, set[i]->f->bin->name, (as_bin_value *)b);
	}

	as_policy_operate policy = as->config.policies.operate;

	policy.gen = AS_POLICY_GEN_EQ;
	policy.exists = AS_POLICY_EXISTS_UPDATE;
	ops.gen = rec->gen;
	ops.ttl = AS_RECORD_NO_CHANGE_TTL;

	as_record *op_rec = NULL;
	as_status status = aerospike_key_operate(as, error, &policy, &rec->key,
			&ops, &op_rec);

	if (status == AEROSPIKE_OK) {
		if (op_rec != NULL) {
			rec->gen = op_rec->gen;
		}

		for (uint32_t i = 0; i < n; i++) {
			apply_value(set[i]);
		}
	}
	else {
		for (uint32_t i = 0; i < n; i++) {
			set_error(set[i]->f, status, error->message);
		}
	}

	if (verbose && refused_values(status)) {
		char names[BIN_NAMES_SZ];

		bin_names(set, n, names, sizeof(names));
		ver("Record %s: server refused the vector or language blob fix of "
				"%s: %d - %s", dig, names, error->code, error->message);
	}

	as_record_destroy(op_rec);
	as_operations_destroy(&ops);

	return status;
}

// Writes the values in rounds until one isn't refused, then each list/map
// left on its own, since the server may refuse one for a reason the check
// didn't predict. Returns false if a write failed for a reason other than a
// refusal, which ends the fix.
static bool
write_values(aerospike *as, as_record *rec, fix_value *vals, uint32_t n_vals,
		const char *dig)
{
	fix_value **set = safe_malloc(sizeof(fix_value *) * n_vals);
	const fix_value *refused_alone = NULL;
	uint32_t prev_n = 0;
	as_error error;
	as_status status = AEROSPIKE_OK;

	for (int round = ROUND_ALL; round < N_ROUNDS; round++) {
		uint32_t n = 0;

		for (uint32_t i = 0; i < n_vals; i++) {
			if (in_round(&vals[i], (fix_round)round)) {
				set[n++] = &vals[i];
			}
		}

		// Nothing is written until a round succeeds, so a round with as
		// many values as the one before holds the same ones.
		if (n == 0 || n == prev_n) {
			continue;
		}

		prev_n = n;
		status = write_set(as, rec, set, n, dig, &error);

		if (status == AEROSPIKE_OK) {
			break;
		}

		if (! refused_values(status)) {
			goto done;
		}

		refused_alone = n == 1 ? set[0] : NULL;
	}

	for (uint32_t i = 0; i < n_vals; i++) {
		fix_value *v = &vals[i];

		if (! v->is_cdt || v->f->written || v == refused_alone) {
			continue;
		}

		status = write_set(as, rec, &v, 1, dig, &error);

		if (status != AEROSPIKE_OK && ! refused_values(status)) {
			goto done;
		}
	}

	status = AEROSPIKE_OK;

done:
	cf_free(set);

	if (status == AEROSPIKE_OK) {
		return true;
	}

	// An earlier write may have gone through. The others end with this
	// write's error, whether or not they were in it.
	bool partly = false;

	for (uint32_t i = 0; i < n_vals; i++) {
		partly = partly || vals[i].f->written;

		if (! vals[i].f->written) {
			set_error(vals[i].f, status, error.message);
		}
	}

	if (status == AEROSPIKE_ERR_RECORD_GENERATION ||
			status == AEROSPIKE_ERR_RECORD_NOT_FOUND) {
		if (verbose) {
			ver("Record %s: updated or deleted since it was read, vector or "
					"language blob fix %s", dig,
					partly ? "only partly applied" : "not applied");
		}
	}
	else {
		err("Record %s: vector or language blob fix failed%s: %d - %s", dig,
				partly ? ", only partly applied" : "", error.code,
				error.message);
	}

	return false;
}


//==========================================================
// Public API.
//

vector_fix_outcome
vector_fix_record(aerospike *as, as_record *rec, as_vector *findings,
		uint32_t max_depth, uint32_t enabled, vector_stats *vst,
		lang_stats *lst)
{
	fix_value *vals = safe_malloc(sizeof(fix_value) * findings->size);
	uint32_t n_vals;
	uint32_t n_unfixable = prepare_values(findings, max_depth, enabled, vals,
			&n_vals);
	char dig[DIGEST_STR_SZ];

	digest_str(rec, dig);

	bool known = n_vals == 0 || write_values(as, rec, vals, n_vals, dig);

	for (uint32_t i = 0; i < n_vals; i++) {
		if (vals[i].is_cdt) {
			cf_free(vals[i].data);
		}
	}

	cf_free(vals);

	// Each kind of each finding the run fixes counts once, as fixed or
	// failed, under its kind's counters: [0] for a bin of that kind, [1] for
	// a list or map that holds it.
	const struct {
		uint32_t kind;
		uint64_t *fixed[2];
		uint64_t *failed[2];
	} kinds[] = {
		{ CDT_WALK_VECTOR, { &vst->fixed, &vst->cdt_fixed },
				{ &vst->fix_failed, &vst->cdt_fix_failed } },
		{ CDT_WALK_LANG, { &lst->fixed, &lst->cdt_fixed },
				{ &lst->fix_failed, &lst->cdt_fix_failed } }
	};
	bool vector_left = false;

	for (uint32_t i = 0; i < findings->size; i++) {
		const vector_finding *f = as_vector_get(findings, i);
		as_bytes_type type = as_bytes_get_type((as_bytes *)f->bin->valuep);
		uint32_t cdt = is_cdt_type(type) ? 1 : 0;

		for (uint32_t k = 0; k < sizeof(kinds) / sizeof(kinds[0]); k++) {
			uint32_t kind = kinds[k].kind;

			if ((f->kinds & kind) == 0) {
				continue;
			}

			bool fixed = (f->fixed_kinds & kind) != 0;

			if (kind == CDT_WALK_VECTOR) {
				vector_left = vector_left || ! fixed;
			}

			if ((enabled & kind) != 0) {
				stat_add(fixed ? kinds[k].fixed[cdt] : kinds[k].failed[cdt], 1);
			}
		}
	}

	if (n_unfixable != 0 && verbose) {
		ver("Record %s: %u list/map finding(s) not fixed: vector or language "
				"blob bytes in an ordered list or a map key, or nested too "
				"deep, or corrupt", dig, n_unfixable);
	}

	if (! known) {
		return VECTOR_FIX_UNKNOWN;
	}

	return vector_left ? VECTOR_FIX_LEFT : VECTOR_FIX_DONE;
}
