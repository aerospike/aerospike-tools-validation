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

// Progress and the summary, as standard error shows them: a progress bar and
// tables on a terminal, and JSON lines when standard error is redirected. The
// tables and the summary line are built from one run_summary, so they show the
// same counts.

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <backup.h>


//==========================================================
// Typedefs & constants.
//

#define STATUS_VERSION 1
#define PROGRESS_BAR_WIDTH 40
#define PROGRESS_BAR_MIN_WIDTH 10
#define PROGRESS_LINE_SZ 512

// The scan's progress, as the status line and the bar show it.
typedef struct progress_s {
	uint64_t scanned; // records read so far
	uint64_t total; // expected records; 0 when unknown
	uint64_t rate; // records per second
	uint64_t with_findings; // report lines written so far
	uint64_t output_bytes; // bytes written to the report so far
	bool done; // the scan completed
} progress;

// The run's counts, as the summary tables and the summary line show them.
typedef struct run_summary_s {
	bool cdt_fix;
	bool vector_fix;
	bool lang_fix;
	bool check_map_keys; // the Invalid Keys counts exist
	bool lang_checked; // the language blob counts exist

	uint64_t records_scanned;
	uint64_t records_with_findings;
	uint32_t node_count;
	uint64_t output_bytes;

	cdt_stats lists;
	cdt_stats maps;

	uint32_t max_depth;
	uint32_t deepest; // at most max_depth + 1, which means deeper
	uint64_t depth_over;
	uint64_t depth_over_strict;
	uint64_t depth_fix_skipped;

	vector_stats vectors;
	uint64_t list_fixes_skipped_vector;

	lang_stats langs;

	bool recheck; // --recheck: the three counts below exist
	uint64_t records_requested; // the report's records, each digest once
	uint64_t records_not_found;
	uint64_t records_changed; // read at another generation than the report's
} run_summary;


//==========================================================
// Public API.
//

// Copies the counts of a run whose worker threads have finished.
void summary_init(run_summary *s, const backup_config *conf,
		uint32_t node_count);

// 0 to 99 while the scan runs, and 100 once it's done.
uint32_t progress_percent(const progress *p);

// The seconds left, or -1 when unknown.
int64_t progress_eta(const progress *p);

// The status line, without a line feed. 'ts' is the time, ISO 8601 in UTC.
void progress_status(char *out, size_t out_sz, const progress *p,
		const char *ts);

// The progress bar, as a terminal of 'cols' columns shows it: narrower than
// PROGRESS_BAR_WIDTH when the line wouldn't fit, without the bar when there's
// no room for PROGRESS_BAR_MIN_WIDTH, and cut to fit. 0 for no limit.
void progress_bar(char *out, size_t out_sz, const progress *p, uint32_t cols);

// The summary line, without a line feed. The caller frees it.
char *summary_json(const run_summary *s, const char *ts);

// The summary tables, as the terminal shows them, ending in a line feed. The
// caller frees them.
char *summary_text(const run_summary *s);
