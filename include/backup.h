/*
 * Aerospike Backup
 *
 * Copyright (c) 2008-2026 Aerospike, Inc. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
 * of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

#pragma once

#include <stdint.h>

#include <shared.h>
#include <lang_blob.h>
#include <password.h>
#include <scan_plan.h>
#include <vector_check.h>

#define DEFAULT_PARALLEL 10                         ///< With --node-list, scan up to this many nodes
                                                    ///  at once by default.
#define DEFAULT_PARALLEL_RANGES 1                   ///< Otherwise, scan this many partition ranges
                                                    ///  at once by default. Each reads from every
                                                    ///  node at once.
#define MAX_PARALLEL 100                            ///< Allow up to this many scans at once.
#define THREAD_POOL_MAX 256                         ///< The most client threads a partition scan asks for.


#define DEFAULT_CDT_MAX_DEPTH 64                    ///< Server 8.2 rejects lists/maps nested
                                                    ///  deeper than this.
#define EXIT_CDT_DEPTH 3                            ///< Exit code for --fail-on-cdt-depth.
#define EXIT_VECTOR 4                               ///< Exit code for --fail-on-vector.
#define EXIT_INVALID_KEYS 5                         ///< Exit code for --fail-on-invalid-keys.

// Only used for counters: nothing else is ordered by them, and final values
// are read after the worker threads are joined.
#define atomic_incr(_target) __atomic_add_fetch(_target, 1, __ATOMIC_RELAXED)
#define atomic_add(_target, _value) __atomic_add_fetch(_target, _value, __ATOMIC_RELAXED)
#define atomic_load(_target) __atomic_load_n(_target, __ATOMIC_RELAXED)
#define atomic_store(_target, _value) __atomic_store_n(_target, _value, __ATOMIC_RELAXED)

// Raises *target to value if value is larger.
static inline void
atomic_max(uint32_t *target, uint32_t value)
{
	uint32_t cur = atomic_load(target);

	while (value > cur && ! __atomic_compare_exchange_n(target, &cur, value,
			false, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
	}
}

typedef struct cdt_stats_s {
	uint64_t count;
	uint64_t fixed;

	uint64_t need_fix;
	uint64_t nf_failed;
	uint64_t nf_order;
	uint64_t nf_padding;
	uint64_t fix_skipped; // bins whose list fix was skipped, for any reason

	uint64_t cannot_fix;
	uint64_t cf_dupkey; // map top level only
	uint64_t cf_nonstorage;
	uint64_t cf_corrupt;
	uint64_t cf_invalidkey; // includes sub levels
} cdt_stats;

///
/// The global backup configuration and stats shared by all backup threads and the counter thread.
///
typedef struct {
	char* host;
	char* tls_name;                     ///< The TLS name of each host that doesn't give one.
	char* prefer_racks;                 ///< The racks to read from, by preference.
	bool use_services_alternate;
	int32_t port;
	char* user;
	char* password;
	bool remove_files;
	char* bin_list;
	char* node_list;
	char* set_list;                     ///< --set as given: comma-separated set names.
	as_vector sets_v;                   ///< The sets to check, char[AS_SET_MAX_SIZE]
	                                    ///  each. Empty for all sets.
	struct as_exp* set_filter;          ///< Passes the records of sets_v, when it
	                                    ///  has more than one set.

	as_config_tls tls;
	sa_config sa;                       ///< The Secret Agent, for secrets: passwords.

	aerospike* as;                      ///< The Aerospike client to be used for the node scans.
	as_policy_scan* policy;             ///< The scan policy to be used for the node scans.
	as_scan* scan;                      ///< The scan configuration to be used for the node scans.
	char* output_file;                  ///< The output file, or "-" for stdout.
	bool include_bin_data;              ///< Adds each reported bin's bytes to the report.
	bool fail_on_skipped;               ///< Stop when a config file was skipped.
	int32_t parallel;                   ///< How many scans run at once: nodes with
	                                    ///  --node-list, partition ranges otherwise. 0
	                                    ///  until set, then the mode's default.
	uint64_t max_records;               ///< Check at most this many records in all. 0
	                                    ///  for no limit.
	uint64_t rec_count_estimate;        ///< The number of objects to be backed up. This can change
	                                    ///  during the backup, so it's just treated as an estimate.
	uint64_t rec_count_reported;        ///< The report lines written so far.
	uint64_t rec_count_checked;         ///< The records checked so far.
	uint64_t report_bytes;              ///< The bytes written to the report so far.
	char* auth_mode;					///< Authentication mode

	char* partition_str;
	as_vector filters_v;

	bool cdt_fix;
	bool check_map_keys;
	bool cdt_depth_only;                ///< Only run the depth and map-key walk.
	bool fail_on_cdt_depth;             ///< Exit with EXIT_CDT_DEPTH if a bin is too deep.
	uint32_t cdt_max_depth;             ///< Deepest list/map nesting level allowed.

	cdt_stats cdt_list;
	cdt_stats cdt_map;

	uint64_t cdt_depth_over;            ///< Bins with a list/map holding elements or flags nested too deep.
	uint64_t cdt_depth_over_strict;     ///< Bins too deep only through empty lists/maps.
	uint64_t cdt_fix_skipped_depth;     ///< List/map fixes skipped because the bin is too deep.
	uint64_t cdt_dup_unchecked;         ///< Map bins whose duplicate-key check stopped early.
	uint32_t cdt_deepest;               ///< Deepest list/map level seen, at most
	                                    ///  cdt_max_depth + 1.

	bool vector_fix;                    ///< Rewrite what server 8.2.1 refuses as a vector.
	bool vector_only;                   ///< Only run the vector and depth checks.
	bool lang_fix;                      ///< Rewrite language-specific blobs as blobs.
	bool fail_on_vector;                ///< Exit with EXIT_VECTOR on a vector finding.
	bool fail_on_invalid_keys;          ///< Exit with EXIT_INVALID_KEYS on an Invalid Keys
	                                    ///  finding.

	vector_stats vector;
	lang_stats lang;
	uint64_t cdt_fix_skipped_vector;    ///< List fixes skipped because the record
	                                    ///  still holds vector findings.

	char* recheck_file;                 ///< --recheck: the report to read, or "-".
	as_vector recheck_v;                ///< Its records, recheck_rec each, by digest.
	uint64_t recheck_not_found;         ///< Named records no longer there.
	uint64_t recheck_changed;           ///< Named records with another generation.
} backup_config;

///
/// The per-node information pushed to the job queue and picked up by the backup threads.
///
typedef struct {
	backup_config* conf;                ///< The global backup configuration and stats.
	char node_name[AS_NODE_NAME_SIZE];  ///< The node to scan, without use_partition_filter.
	char label[48];                     ///< What the job scans, for the log.
	FILE* shared_fd;                    ///< The output file, shared by all threads.
	uint64_t max_records;               ///< The job's share of --max-records. 0 for no limit.
	uint32_t records_per_second;        ///< The job's share of --records-per-second.

	as_partition_filter filter; // partition ranges/digest to be backed up
	bool use_partition_filter;
	bool recheck;                       ///< Read batch_count records of recheck_v from batch_start.
	uint32_t batch_start;
	uint32_t batch_count;
} backup_thread_args;

///
/// The context of one scan job. Each validation thread creates one for each job it runs. In
/// a partition scan of several nodes, the client's node threads share it, so its counters
/// change only atomically.
///
typedef struct {
	char node_name[AS_NODE_NAME_SIZE];  ///< The node ID of the currently processed cluster node.
	backup_config *conf;                ///< The global backup configuration and stats. Copied from
	                                    ///  backup_thread_args.conf.
	FILE* fd;                           ///< The output file. Copied from
	                                    ///  backup_thread_args.shared_fd.
	uint64_t rec_count_node;            ///< Counts the number of records read from the currently
	                                    ///  processed cluster node.
	uint64_t byte_count_node;           ///< Counts the number of bytes written to the output file
	                                    ///  for the currently processed cluster node.
	uint32_t cdt_deepest;               ///< Deepest list/map level seen in this node's scan.
	bool failed;                        ///< The scan callback stopped the scan early. The
	                                    ///  client reports such a scan as successful.
} per_node_context;
