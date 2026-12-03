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

#pragma once

//==========================================================
// Includes.
//

#include <stdint.h>


//==========================================================
// Typedefs & constants.
//

// Particle type 16. Server 8.2.1 reads it as a vector; earlier servers stored
// it as an opaque blob.
#define VECTOR_PARTICLE_TYPE 16

// The version 1 header: version, element type, then a little-endian 32-bit
// dimension count.
#define VECTOR_HEADER_SZ 6
#define VECTOR_FORMAT_VERSION 1
// The elements may take at most this many bytes.
#define VECTOR_MAX_ELEMENTS_BYTES (1u << 18)

// Why a value fails server 8.2.1's vector check, in the order the server
// checks. Each rule assumes the ones before it passed, so a value counts under
// the first rule it fails.
typedef enum {
	VECTOR_OK,
	VECTOR_SHORT,
	VECTOR_VERSION,
	VECTOR_ELEMENT_TYPE,
	VECTOR_NO_DIMENSIONS,
	VECTOR_TOO_MANY_DIMENSIONS,
	VECTOR_SIZE,
	VECTOR_NON_FINITE,

	VECTOR_N_RESULTS
} vector_result;


//==========================================================
// Public API.
//

// Checks a type-16 value the way server 8.2.1 does (vector_check_structure()
// then vector_check_all() in as/src/base/particle_vector.c).
vector_result vector_check(const uint8_t *buf, uint32_t sz);

// The summary line a result counts under.
const char *vector_result_str(vector_result res);
