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
} fix_value;

// The bins each write attempt carries. Each round is a subset of the one
// before it.
typedef enum {
	ROUND_ALL,
	ROUND_NO_OTHER, // without list/maps that hold other findings
	ROUND_TYPE16, // the type-16 bins only
	N_ROUNDS
} fix_round;

// The digest as the output file's "+ d" line writes it.
#define DIGEST_STR_SZ (28 + 1)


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

static uint32_t
round_size(const fix_value *vals, uint32_t n_vals, fix_round round)
{
	uint32_t n = 0;

	for (uint32_t i = 0; i < n_vals; i++) {
		n += in_round(&vals[i], round) ? 1 : 0;
	}

	return n;
}

// On success, rec->gen is set to the record's new generation.
static as_status
write_round(aerospike *as, as_record *rec, const fix_value *vals,
		uint32_t n_vals, fix_round round, as_error *error)
{
	as_operations ops;

	as_operations_init(&ops, (uint16_t)round_size(vals, n_vals, round));

	for (uint32_t i = 0; i < n_vals; i++) {
		const fix_value *v = &vals[i];

		if (! in_round(v, round)) {
			continue;
		}

		as_bytes *b = as_bytes_new_wrap(v->data, v->sz, false);

		as_bytes_set_type(b, v->type);
		as_operations_add_write(&ops, v->f->bin->name, (as_bin_value *)b);
	}

	as_policy_operate policy = as->config.policies.operate;

	policy.gen = AS_POLICY_GEN_EQ;
	policy.exists = AS_POLICY_EXISTS_UPDATE;
	ops.gen = rec->gen;
	ops.ttl = AS_RECORD_NO_CHANGE_TTL;

	as_record *op_rec = NULL;
	as_status status = aerospike_key_operate(as, error, &policy, &rec->key,
			&ops, &op_rec);

	if (status == AEROSPIKE_OK && op_rec != NULL) {
		rec->gen = op_rec->gen;
	}

	as_record_destroy(op_rec);
	as_operations_destroy(&ops);

	return status;
}

// Changes the scanned bin to what was written.
static void
apply_value(const fix_value *v)
{
	as_bytes *b = (as_bytes *)v->f->bin->valuep;

	v->f->written = true;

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


//==========================================================
// Public API.
//

bool
vector_fix_record(aerospike *as, as_record *rec, as_vector *findings,
		uint32_t max_depth, vector_stats *st)
{
	fix_value *vals = cf_malloc(sizeof(fix_value) * findings->size);
	uint32_t n_vals = 0;
	uint32_t n_unfixable = 0;

	for (uint32_t i = 0; i < findings->size; i++) {
		vector_finding *f = as_vector_get(findings, i);
		as_bytes *b = (as_bytes *)f->bin->valuep;
		as_bytes_type type = as_bytes_get_type(b);

		if (type == AS_BYTES_VECTOR) {
			// A blob holding the scanned bytes, wrapped without a copy.
			vals[n_vals++] = (fix_value){ .f = f, .data = as_bytes_get(b),
					.sz = as_bytes_size(b), .type = AS_BYTES_BLOB };
			continue;
		}

		if (! cdt_walk_vectors_fixable(f->walk_flags)) {
			n_unfixable++;
			continue;
		}

		uint32_t sz = as_bytes_size(b);
		uint8_t *copy = cf_malloc(sz);
		uint32_t value_sz;

		memcpy(copy, as_bytes_get(b), sz);

		if (! cdt_walk_fix_vectors(copy, sz, max_depth, &value_sz)) {
			cf_free(copy);
			n_unfixable++;
			continue;
		}

		vals[n_vals++] = (fix_value){ .f = f, .data = copy, .sz = value_sz,
				.type = type, .is_cdt = true };
	}

	char dig[DIGEST_STR_SZ];
	as_error error;
	as_status status = AEROSPIKE_OK;
	int written = -1;
	uint32_t prev_n = 0;

	digest_str(rec, dig);

	for (int round = ROUND_ALL; round < N_ROUNDS; round++) {
		uint32_t n = round_size(vals, n_vals, (fix_round)round);

		if (n == 0 || n == prev_n) {
			continue;
		}

		prev_n = n;
		status = write_round(as, rec, vals, n_vals, (fix_round)round, &error);

		if (status == AEROSPIKE_OK) {
			written = round;
			break;
		}

		if (! refused_values(status)) {
			break;
		}

		ver("Record %s: server refused the vector fix (%d - %s)", dig,
				error.code, error.message);
	}

	uint32_t n_fixed = 0;
	uint32_t n_failed = 0;
	uint32_t n_cdt_fixed = 0;
	uint32_t n_cdt_failed = n_unfixable;

	for (uint32_t i = 0; i < n_vals; i++) {
		fix_value *v = &vals[i];

		bool fixed = written >= 0 && in_round(v, (fix_round)written);

		if (fixed) {
			apply_value(v);
		}

		if (v->is_cdt) {
			n_cdt_fixed += fixed ? 1 : 0;
			n_cdt_failed += fixed ? 0 : 1;
			cf_free(v->data);
		}
		else {
			n_fixed += fixed ? 1 : 0;
			n_failed += fixed ? 0 : 1;
		}
	}

	cf_free(vals);

	stat_add(&st->fixed, n_fixed);
	stat_add(&st->fix_failed, n_failed);
	stat_add(&st->cdt_fixed, n_cdt_fixed);
	stat_add(&st->cdt_fix_failed, n_cdt_failed);

	if (n_unfixable != 0) {
		ver("Record %s: %u list/map bin(s) not fixed: vector bytes in an "
				"ordered list or a map key, or nested too deep, or corrupt",
				dig, n_unfixable);
	}

	if (written < 0 && n_vals != 0) {
		if (status == AEROSPIKE_ERR_RECORD_GENERATION ||
				status == AEROSPIKE_ERR_RECORD_NOT_FOUND) {
			ver("Record %s: updated or deleted since it was read, vector fix "
					"not applied", dig);
		}
		else {
			err("Record %s: vector fix failed: %d - %s", dig, error.code,
					error.message);
		}
	}

	return n_failed + n_cdt_failed == 0;
}
