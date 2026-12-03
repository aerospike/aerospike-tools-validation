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

#include <stdbool.h>
#include <stdint.h>


//==========================================================
// Typedefs & constants.
//

#define CDT_WALK_MAX_DEPTH 255

// A list/map nested deeper than the limit that holds elements or flags.
// Server 8.2 rejects it.
#define CDT_WALK_OVER 0x01u
// Only an empty list/map without flags is too deep. Server 8.2.0 accepts it;
// server 8.2.1+ and the msgpack deserializer (client 7.6+, UDFs) do not.
#define CDT_WALK_EMPTY_OVER 0x02u
// A map key that is not an integer, string or blob.
#define CDT_WALK_INVALID_KEY 0x04u
#define CDT_WALK_CORRUPT 0x08u
// A list element or map value is a string/blob whose first content byte is 16,
// the vector subtype - server 8.2.1 refuses to write the list/map. Map keys,
// and anything inside a list/map used as a map key, are not checked here.
#define CDT_WALK_VECTOR 0x10u
// One of those vectors is in an ordered list, at any level above it. Changing
// its subtype could put that list out of order.
#define CDT_WALK_VECTOR_ORDERED 0x20u

typedef struct cdt_walk_result_s {
	uint32_t flags;
	uint32_t depth; // deepest list/map level reached, at most max_depth + 1
	uint32_t sz; // bytes in the top-level value, set when the walk completes
	uint32_t n_vectors; // vectors found, before the walk stopped
} cdt_walk_result;


//==========================================================
// Public API.
//

// Walks one msgpack value without recursion. OVER and CORRUPT stop the walk;
// the other flags do not. Bytes after the value are not examined.
void cdt_walk(const uint8_t *buf, uint32_t buf_sz, uint32_t max_depth,
		bool check_keys, cdt_walk_result *res);

// The same walk, without the map key check, that also changes the subtype
// byte of each vector it finds from 16 to 4 (blob). The length is unchanged.
// Only a walk that ends without OVER, CORRUPT or VECTOR_ORDERED patches every
// vector safely.
void cdt_walk_fix_vectors(uint8_t *buf, uint32_t buf_sz, uint32_t max_depth,
		cdt_walk_result *res);
