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
#include <vector_check.h>


//==========================================================
// Inlines & macros.
//

// Whether the vector fix can patch a list/map's vector bytes: the walk saw
// all of the value, and no vector is in an ordered list, whose order the
// change could break.
static inline bool
cdt_vectors_fixable(uint32_t walk_flags)
{
	return (walk_flags & (CDT_WALK_OVER | CDT_WALK_CORRUPT |
			CDT_WALK_VECTOR_ORDERED)) == 0;
}


//==========================================================
// Public API.
//

bool
vector_fix_record(aerospike *as, as_record *rec, backup_config *bc)
{
	as_operations ops;
	uint32_t n_vector = 0;
	uint32_t n_cdt = 0;
	uint32_t n_cdt_unfixable = 0;

	as_operations_inita(&ops, (uint16_t)rec->bins.size);

	for (int32_t i = 0; i < rec->bins.size; ++i) {
		as_bin *bin = &rec->bins.entries[i];
		as_val *val = (as_val *)bin->valuep;

		if (val->type != AS_BYTES) {
			continue;
		}

		as_bytes *b = (as_bytes *)val;
		uint8_t *buf = as_bytes_get(b);
		uint32_t buf_sz = as_bytes_size(b);

		if (vector_is_bin(b)) {
			if (vector_check(buf, buf_sz) == VECTOR_OK) {
				continue;
			}

			// Wraps the scanned bytes - a new as_bytes is a blob.
			as_operations_add_write(&ops, bin->name,
					(as_bin_value *)as_bytes_new_wrap(buf, buf_sz, false));
			n_vector++;
			continue;
		}

		as_bytes_type b_type = as_bytes_get_type(b);

		if (b_type != AS_BYTES_LIST && b_type != AS_BYTES_MAP) {
			continue;
		}

		cdt_walk_result wr;

		cdt_walk(buf, buf_sz, bc->cdt_max_depth, false, &wr);

		if ((wr.flags & CDT_WALK_VECTOR) == 0) {
			continue;
		}

		if (! cdt_vectors_fixable(wr.flags)) {
			err("Bin %s: vector bytes not fixed - %s", bin->name,
					(wr.flags & CDT_WALK_VECTOR_ORDERED) != 0 ?
							"they are in an ordered list" :
							"the list/map is too deep or corrupt");
			n_cdt_unfixable++;
			continue;
		}

		uint8_t *copy = cf_malloc(buf_sz);

		memcpy(copy, buf, buf_sz);
		cdt_walk_fix_vectors(copy, buf_sz, bc->cdt_max_depth, &wr);

		as_bytes *nb = as_bytes_new_wrap(copy, buf_sz, true);

		as_bytes_set_type(nb, b_type);
		as_operations_add_write(&ops, bin->name, (as_bin_value *)nb);
		n_cdt++;
	}

	atomic_add(&bc->cdt_vector_fix_failed, n_cdt_unfixable);

	if (n_vector + n_cdt == 0) {
		as_operations_destroy(&ops);
		return n_cdt_unfixable == 0;
	}

	as_policy_operate policy = as->config.policies.operate;

	policy.gen = AS_POLICY_GEN_EQ;
	policy.exists = AS_POLICY_EXISTS_UPDATE;
	ops.gen = rec->gen;
	ops.ttl = AS_RECORD_NO_CHANGE_TTL;

	as_error error;
	as_record *op_rec = NULL;
	as_status status = aerospike_key_operate(as, &error, &policy, &rec->key,
			&ops, &op_rec);

	as_record_destroy(op_rec);
	as_operations_destroy(&ops);

	if (status != AEROSPIKE_OK) {
		if (status == AEROSPIKE_ERR_RECORD_GENERATION) {
			inf("Record updated since it was read, vector fix not applied");
		}
		else {
			err("Vector fix: aerospike_key_operate() returned %d - %s",
					error.code, error.message);
		}

		atomic_add(&bc->vector_fix_failed, n_vector);
		atomic_add(&bc->cdt_vector_fix_failed, n_cdt);
		return false;
	}

	atomic_add(&bc->vector_fixed, n_vector);
	atomic_add(&bc->cdt_vector_fixed, n_cdt);

	// Match the record to what was written.
	for (int32_t i = 0; i < rec->bins.size; ++i) {
		as_val *val = (as_val *)rec->bins.entries[i].valuep;

		if (val->type != AS_BYTES) {
			continue;
		}

		as_bytes *b = (as_bytes *)val;
		uint8_t *buf = as_bytes_get(b);
		uint32_t buf_sz = as_bytes_size(b);
		as_bytes_type b_type = as_bytes_get_type(b);

		if (vector_is_bin(b)) {
			if (vector_check(buf, buf_sz) != VECTOR_OK) {
				as_bytes_set_type(b, AS_BYTES_BLOB);
			}
		}
		else if (b_type == AS_BYTES_LIST || b_type == AS_BYTES_MAP) {
			cdt_walk_result wr;

			cdt_walk(buf, buf_sz, bc->cdt_max_depth, false, &wr);

			if ((wr.flags & CDT_WALK_VECTOR) != 0 &&
					cdt_vectors_fixable(wr.flags)) {
				cdt_walk_fix_vectors(buf, buf_sz, bc->cdt_max_depth, &wr);
			}
		}
	}

	return n_cdt_unfixable == 0;
}
