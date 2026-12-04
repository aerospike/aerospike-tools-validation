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

#include <stdbool.h>
#include <stddef.h>

#include <vector_check.h>


//==========================================================
// Typedefs & constants.
//

enum {
	ELEMENT_FLOAT16 = 1,
	ELEMENT_INT32 = 2,
	ELEMENT_FLOAT = 3,
	ELEMENT_DOUBLE = 4
};


//==========================================================
// Inlines & macros.
//

// The format is little-endian whatever the host is.
static inline uint64_t
read_le(const uint8_t *p, uint32_t n)
{
	uint64_t v = 0;

	for (uint32_t i = n; i != 0; i--) {
		v = v << 8 | p[i - 1];
	}

	return v;
}

static inline uint32_t
element_size(uint8_t type)
{
	switch (type) {
	case ELEMENT_FLOAT16:
		return 2;
	case ELEMENT_INT32:
	case ELEMENT_FLOAT:
		return 4;
	case ELEMENT_DOUBLE:
		return 8;
	default:
		return 0;
	}
}

// An all-ones exponent is Inf or NaN. int32 elements are always finite.
static bool
elements_finite(uint8_t type, uint32_t dims, const uint8_t *p)
{
	uint32_t sz = element_size(type);
	uint64_t exp_mask;

	switch (type) {
	case ELEMENT_FLOAT16:
		exp_mask = 0x7c00;
		break;
	case ELEMENT_FLOAT:
		exp_mask = 0x7f800000;
		break;
	case ELEMENT_DOUBLE:
		exp_mask = 0x7ff0000000000000;
		break;
	default:
		return true;
	}

	for (uint32_t i = 0; i < dims; i++) {
		if ((read_le(p + (size_t)i * sz, sz) & exp_mask) == exp_mask) {
			return false;
		}
	}

	return true;
}


//==========================================================
// Public API.
//

vector_result
vector_check(const uint8_t *buf, uint32_t sz)
{
	if (sz < VECTOR_HEADER_SZ) {
		return VECTOR_SHORT;
	}

	if (buf[0] != VECTOR_FORMAT_VERSION) {
		return VECTOR_VERSION;
	}

	uint8_t type = buf[1];
	uint32_t ele_sz = element_size(type);

	if (ele_sz == 0) {
		return VECTOR_ELEMENT_TYPE;
	}

	uint32_t dims = (uint32_t)read_le(buf + 2, 4);

	if (dims == 0) {
		return VECTOR_NO_DIMENSIONS;
	}

	if (dims > VECTOR_MAX_ELEMENTS_BYTES / ele_sz) {
		return VECTOR_TOO_MANY_DIMENSIONS;
	}

	if ((size_t)sz != VECTOR_HEADER_SZ + (size_t)dims * ele_sz) {
		return VECTOR_SIZE;
	}

	if (! elements_finite(type, dims, buf + VECTOR_HEADER_SZ)) {
		return VECTOR_NON_FINITE;
	}

	return VECTOR_OK;
}

const char *
vector_result_str(vector_result res)
{
	static const char *const strs[VECTOR_N_RESULTS] = {
		[VECTOR_OK] = "Valid",
		[VECTOR_SHORT] = "Short",
		[VECTOR_VERSION] = "Version",
		[VECTOR_ELEMENT_TYPE] = "Element type",
		[VECTOR_NO_DIMENSIONS] = "No dimensions",
		[VECTOR_TOO_MANY_DIMENSIONS] = "Too many dimensions",
		[VECTOR_SIZE] = "Size",
		[VECTOR_NON_FINITE] = "Non-finite"
	};

	return res < VECTOR_N_RESULTS ? strs[res] : "Unknown";
}
