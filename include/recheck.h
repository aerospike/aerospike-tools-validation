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

#include <aerospike/aerospike_batch.h>
#include <aerospike/as_error.h>
#include <aerospike/as_key.h>
#include <aerospike/as_record.h>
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
	uint8_t *key_buf; // a string (NUL-terminated) or bytes; owned
	uint32_t key_sz;
	uint32_t line; // the record's order in the report, for recheck_load()
} recheck_rec;

#define RECHECK_WHY_SZ 128

// Records per job.
#ifndef RECHECK_JOB
#define RECHECK_JOB 1000
#endif

// Records per batch read. A read holds its records, with every bin, until
// they're checked, so it's kept to a few, which still costs far less than a
// scan.
#ifndef RECHECK_BATCH
#define RECHECK_BATCH 100
#endif

// One job: 'n' records from 'recs', read in batches of at most RECHECK_BATCH.
typedef struct recheck_job_s {
	const recheck_rec *recs;
	uint32_t n;
	const char *ns;
	// The job's share of --records-per-second, or 0.
	uint32_t records_per_second;
	// Reads a batch by digest. Each row comes with result
	// AEROSPIKE_NO_RESPONSE, which a row the read didn't reach keeps.
	as_status (*read)(void *udata, as_error *ae, as_batch_records *batch);
	// Checks a record read, with its key rebuilt by recheck_key(). Returns
	// false to stop the run.
	bool (*check)(void *udata, as_record *rec);
	void *udata;
	// Set to stop the run, as on Ctrl-C.
	volatile bool *stop;
} recheck_job;

// What a job read.
typedef struct recheck_job_result_s {
	uint64_t not_found; // deleted or expired since the report
	uint64_t changed; // read at a generation other than the report's
	uint32_t not_read; // read with another error, or not reached
	as_status first_status; // the first record not read: why
	as_digest_value first_digest; // and its digest
	bool stopped; // check() returned false, or *stop was set
} recheck_job_result;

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
// the report had one, so a report line can repeat it. A float key, which
// servers don't store, isn't repeated.
void recheck_key(const recheck_rec *r, const char *ns, as_key *key);

// Reads and checks a job's records. A record that can't be read is counted,
// and the others are still checked: the caller fails the job if any wasn't
// read. With records_per_second, each batch is paced to it, unless the run
// stopped.
void recheck_run_job(const recheck_job *job, recheck_job_result *res);
