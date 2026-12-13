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
// An element at any level, map keys included, is a string/blob whose first
// content byte is 16, the vector subtype. Server 8.2.1 refuses to write such a
// list/map.
#define CDT_WALK_VECTOR 0x10u
// One of those vectors is in an ordered list, at any level above it. Changing
// its subtype could put that list out of order.
#define CDT_WALK_VECTOR_ORDERED 0x20u
// One of those vectors is a map key, or is inside a list/map used as a map key.
// Changing its subtype could reorder the map or collide with another key.
#define CDT_WALK_VECTOR_KEY 0x40u
// The same three for language-specific blobs: a string/blob whose first
// content byte is 7 to 12, the type an old client's serializer stored.
#define CDT_WALK_LANG 0x80u
#define CDT_WALK_LANG_ORDERED 0x100u
#define CDT_WALK_LANG_KEY 0x200u

typedef struct cdt_walk_result_s {
	uint32_t flags;
	uint32_t depth; // deepest list/map level reached, at most max_depth + 1
	uint32_t sz; // bytes in the top-level value, set when the walk completes
} cdt_walk_result;


//==========================================================
// Public API.
//

// Walks one msgpack value without recursion. OVER and CORRUPT stop the walk;
// the other flags do not. Bytes after the value are not examined.
void cdt_walk(const uint8_t *buf, uint32_t buf_sz, uint32_t max_depth,
		bool check_keys, cdt_walk_result *res);

// Of CDT_WALK_VECTOR and CDT_WALK_LANG, the ones a walk's flags show the fix
// can change: the walk saw all of the value, and none of that kind is in an
// ordered list or a map key.
uint32_t cdt_walk_fixable(uint32_t flags);

// If each of 'kinds' (CDT_WALK_VECTOR, CDT_WALK_LANG) is fixable, changes the
// type byte of each such string/blob to 4 (blob), sets *value_sz to the bytes
// in the top-level value, and returns true. Bytes after the value are left as
// they are. Otherwise leaves buf unchanged and returns false.
bool cdt_walk_fix(uint8_t *buf, uint32_t buf_sz, uint32_t max_depth,
		uint32_t kinds, uint32_t *value_sz);
