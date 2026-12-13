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

// The findings report: one JSON line (NDJSON) for each record with at least
// one finding, naming each bin with findings, each finding's label, whether a
// fix option covers it, and in a fix run, the fix's result.

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <aerospike/as_bin.h>
#include <aerospike/as_record.h>
#include <aerospike/as_status.h>

#include <lang_blob.h>
#include <vector_check.h>


//==========================================================
// Typedefs & constants.
//

#define REPORT_VERSION 1

// "2026-12-08T22:12:28Z" and the NUL.
#define REPORT_TIME_SZ 21

#define REPORT_REASON_SZ 128

// A list/map bin has at most Order, Padding, one unfixable reason (duplicate
// keys, non-storage or Corrupted), Invalid Keys, one depth label, vector bytes
// and language blobs.
#define REPORT_MAX_BIN_FINDINGS 8

// A finding's label is the summary line it counts under.
typedef enum {
	LABEL_ORDER,
	LABEL_PADDING,
	LABEL_DUP_KEYS,
	LABEL_NON_STORAGE,
	LABEL_INVALID_KEYS,
	LABEL_CORRUPTED,
	LABEL_DEPTH_OVER,
	LABEL_DEPTH_EMPTY_OVER,
	LABEL_MALFORMED_VECTOR,
	LABEL_CDT_VECTOR,
	LABEL_LANG_BLOB,
	LABEL_CDT_LANG,

	N_LABELS
} finding_label;

typedef enum {
	FIX_NONE, // no fix option of this run covers the finding
	FIX_FIXED,
	FIX_FAILED,
	FIX_SKIPPED
} fix_result;

typedef struct finding_s {
	finding_label label;
	vector_result rule; // LABEL_MALFORMED_VECTOR: the first rule it fails
	lang_blob lang; // LABEL_LANG_BLOB: the language
	bool fixable; // a fix option covers it, whether or not this run uses it
	fix_result fix;
	char reason[REPORT_REASON_SZ]; // FIX_FAILED and FIX_SKIPPED
} finding;

typedef struct bin_report_s {
	const as_bin *bin;
	uint8_t particle_type;
	uint32_t size; // of the bytes as read
	uint8_t *data; // a copy of the bytes as read, with --include-bin-data
	uint32_t n_findings;
	finding findings[REPORT_MAX_BIN_FINDINGS];
} bin_report;

// One record's findings. Zero-initialized, it is empty and holds no memory,
// so a record without findings costs nothing.
typedef struct record_report_s {
	uint16_t gen; // the generation as read, before any fix
	uint32_t n_bins;
	uint32_t cap;
	bin_report *bins; // in the record's bin order
} record_report;

// A report line, built before it's written.
typedef struct report_line_s {
	char *buf;
	size_t len;
	size_t cap;
} report_line;


//==========================================================
// Public API.
//

// Frees what the report holds, and empties it.
void report_destroy(record_report *rr);

// Adds a finding to the bin's entry, creating it after the bins already in
// the report. Returns NULL if the bin already has REPORT_MAX_BIN_FINDINGS.
finding *report_add(record_report *rr, const as_bin *bin, finding_label label,
		bool fixable);

// The bin's finding with that label, or NULL.
finding *report_find(record_report *rr, const as_bin *bin,
		finding_label label);

// Sets a finding's fix result, and for FIX_FAILED and FIX_SKIPPED its reason.
void report_set_fix(finding *f, fix_result fix, const char *reason);

// Why a write failed: "record changed since it was read" for a generation
// mismatch or a missing record, otherwise "server error <code>: <message>".
void report_status_reason(as_status status, const char *message, char *out,
		size_t out_sz);

// Keeps a copy of each reported bin's bytes, as read, for the data field. Call
// it before any fix changes the record.
void report_copy_data(record_report *rr);

// The current UTC time, as ISO 8601 with a Z suffix.
void report_time(char out[REPORT_TIME_SZ]);

// The label string, as the report and the summary write it. 'out' needs room
// for "Malformed vector: " and the longest rule name.
const char *report_label(const finding *f, char *out, size_t out_sz);

// Appends the record's report line, with its line feed, to 'line', and keeps
// a NUL after it. 'rec' gives the namespace, set, digest and user key; 'rr' the
// generation and findings. The bins 'rr' names must still exist.
void report_format(report_line *line, const as_record *rec,
		const record_report *rr, const char *detected_at, bool include_data);

void report_line_free(report_line *line);
