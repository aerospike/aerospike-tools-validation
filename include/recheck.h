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

// --recheck: the records a findings report names, read from its lines, to be
// read again by digest instead of by a scan.

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>

#include <aerospike/as_key.h>
#include <aerospike/as_vector.h>

//==========================================================
// Typedefs & constants.
//

// The user key types a report line can carry.
typedef enum {
	RECHECK_KEY_NONE,
	RECHECK_KEY_INTEGER,
	RECHECK_KEY_FLOAT,
	RECHECK_KEY_STRING,
	RECHECK_KEY_BYTES
} recheck_key_type;

// One record a report names.
typedef struct recheck_rec_s {
	as_digest_value digest;
	char set[AS_SET_MAX_SIZE];
	bool has_gen;
	uint32_t gen; // the generation the report read
	recheck_key_type key_type;
	int64_t key_int;
	double key_float;
	uint8_t *key_buf; // a string (NUL-terminated) or bytes; owned
	uint32_t key_sz;
} recheck_rec;

#define RECHECK_WHY_SZ 128

//==========================================================
// Public API.
//

// Parses one report line. Only version, namespace, set, digest, generation and
// user_key are read; the line must be a JSON object with version 1, a
// namespace equal to 'ns', and a 40-hex-digit digest. On failure, 'why' says
// what's wrong and 'out' holds nothing to free.
bool recheck_parse_line(const char *line, size_t len, const char *ns,
		recheck_rec *out, char *why, size_t why_sz);

// Reads the report lines of 'fp', named 'name' in errors, into 'recs', a
// vector of recheck_rec, each digest once, the first line's kept. Blank lines
// are skipped. Returns false, with the line number logged, at the first line
// that isn't a report line of namespace 'ns'.
bool recheck_load(FILE *fp, const char *name, const char *ns, as_vector *recs);

// Frees what recheck_load() put in 'recs', and the vector.
void recheck_destroy(as_vector *recs);

// Sets 'key' to the record's namespace, set and digest, and its user key when
// the report had one, so a report line can repeat it.
void recheck_key(const recheck_rec *r, const char *ns, as_key *key);
