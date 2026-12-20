/*
 * Copyright 2015-2026 Aerospike, Inc.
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
#include <sys/ioctl.h>

#include <aerospike/aerospike_batch.h>
#include <aerospike/as_exp.h>

#include <backup.h>
#include <conf.h>
#include <report.h>
#include <scan_plan.h>
#include <recheck.h>
#include <record_check.h>
#include <summary.h>
#include <utils.h>
#include <vector_check.h>

#include <aerospike/as_atomic.h>


//==========================================================
// Typedefs & constants.
//

extern char *aerospike_client_version;  ///< The C client's version string.

static volatile bool stop = false;  ///< Makes background threads exit.


//==========================================================
// Forward Declarations.
//

static void config_default(backup_config* conf);
static bool check_record(per_node_context *pnc, as_record *rec);

static bool parse_partition_range(char* str, as_partition_filter* range);
static bool parse_digest(const char* str, as_partition_filter* filter);
static bool parse_partition_list(const char* partition_str, as_vector* filters_v);

///
/// Closes the output file and frees the associated I/O buffer.
///
/// @param fd      The file descriptor of the output file.
/// @param fd_buf  The I/O buffer that was allocated for the file descriptor.
///
static bool
close_file(FILE **fd, void **fd_buf)
{
	if (*fd == NULL) {
		return true;
	}

	if (verbose) {
		ver("Closing output file");
	}

	if (fflush(*fd) == EOF) {
		err_code("Error while flushing output file");
		return false;
	}

	if (*fd == stdout) {
		if (verbose) {
			ver("Not closing stdout");
		}

		// not closing, but we still have to detach our I/O buffer, as we're going to free it
		setlinebuf(stdout);
	} else {
		if (verbose) {
			ver("Closing file descriptor");
		}

		int32_t fno = fileno(*fd);

		if (fno < 0) {
			err_code("Error while retrieving native file descriptor");
			return false;
		}

		if (fsync(fno) < 0) {
			err_code("Error while flushing kernel buffers");
			return false;
		}

		if (fclose(*fd) == EOF) {
			err_code("Error while closing output file");
			return false;
		}
	}

	cf_free(*fd_buf);
	*fd = NULL;
	*fd_buf = NULL;
	return true;
}

// Whether the output file is missing or a regular file, which may be removed.
// remove() would delete a device, such as /dev/null when run as root, an empty
// directory, or a link, such as /dev/stdout.
static bool
output_path_ok(const char *file_path)
{
	struct stat st;

	if (lstat(file_path, &st) == 0 && ! S_ISREG(st.st_mode)) {
		err("Output file %s isn't a regular file. Give a file, or - for "
				"standard output.", file_path);
		return false;
	}

	return true;
}

///
/// Creates the output file, which holds the report, and allocates an I/O buffer for it.
///
/// @param file_path   The path of the output file to be created, or "-" for stdout.
/// @param fd          The file descriptor of the created output file.
/// @param fd_buf      The I/O buffer allocated for the file descriptor.
///
/// @result            `true`, if successful.
///
static bool
open_file(const char *file_path, FILE **fd, void **fd_buf)
{
	if (verbose) {
		ver("Opening output file %s", file_path);
	}

	if (strcmp(file_path, "-") == 0) {
		if (verbose) {
			ver("output file is stdout");
		}

		*fd = stdout;
	} else {
		if (verbose) {
			ver("Creating output file");
		}

		if (! output_path_ok(file_path)) {
			return false;
		}

		int32_t res = remove(file_path);

		if (res < 0) {
			if (errno != ENOENT) {
				err_code("Error while removing existing output file %s", file_path);
				return false;
			}
		}

		// The report can hold user keys and bin data, so only its owner can
		// read it. O_EXCL doesn't follow a link put there since the remove.
		int fno = open(file_path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC,
				S_IRUSR | S_IWUSR);

		if (fno < 0 || (*fd = fdopen(fno, "w")) == NULL) {
			err_code("Error while creating output file %s", file_path);

			if (fno >= 0) {
				close(fno);
			}

			return false;
		}

		if (verbose) {
			ver("Created new output file %s", file_path);
		}
	}

	*fd_buf = safe_malloc(IO_BUF_SIZE);
	setbuffer(*fd, *fd_buf, IO_BUF_SIZE);

	return true;
}

///
/// Checks one scanned record, and writes its report line to the output file if it has a
/// finding.
///
/// @param pnc  The per-node context.
/// @param val  The record.
///
/// @result     `false` to abort the scan, `true` to keep going.
///
static bool
scan_record(per_node_context *pnc, const as_val *val)
{
	if (stop) {
		if (verbose) {
			ver("Callback detected failure");
		}

		return false;
	}

	as_record *rec = as_record_fromval(val);

	if (rec == NULL) {
		err("Received value of unexpected type %d", (int32_t)as_val_type(val));
		return false;
	}

	if (rec->key.ns[0] == 0) {
		err("Received record without namespace, generation %d, %d bin(s)", rec->gen,
				rec->bins.size);
		return false;
	}

	return check_record(pnc, rec);
}

///
/// Checks one record, scanned or read by --recheck, and writes its report line
/// to the output file if it has a finding.
///
/// @result      `false` to stop the run.
///
static bool
check_record(per_node_context *pnc, as_record *rec)
{
	uint64_t max = pnc->conf->max_records;

	// Each job's scan stops at its share of --max-records, so this only holds
	// the run to the cap if a scan returns more than its share.
	uint64_t checked = atomic_incr(&pnc->conf->rec_count_checked);

	// Counted on every record, capped or not, so the check of max comes second.
	if (max != 0 && checked > max) {
		__atomic_sub_fetch(&pnc->conf->rec_count_checked, 1, __ATOMIC_RELAXED);
		return true;
	}

	record_report rr = { 0 };

	if (! record_check(pnc->conf->as, rec, pnc->conf, &pnc->cdt_deepest, &rr)) {
		report_destroy(&rr);
		return true;
	}

	char detected_at[REPORT_TIME_SZ];
	report_line line = { 0 };

	report_time(detected_at);
	report_format(&line, rec, &rr, detected_at, pnc->conf->include_bin_data);
	report_destroy(&rr);

	// The threads share the output file, so they write one at a time.
	safe_lock();

	bool ok = fwrite(line.buf, 1, line.len, pnc->fd) == line.len;

	safe_unlock();

	uint64_t bytes = line.len;

	report_line_free(&line);

	if (! ok) {
		err_code("Error while writing to the output file");
		return false;
	}

	// With a concurrent partition scan, the client's node threads share pnc.
	atomic_incr(&pnc->rec_count_node);
	atomic_incr(&pnc->conf->rec_count_reported);

	atomic_add(&pnc->byte_count_node, bytes);
	atomic_add(&pnc->conf->report_bytes, bytes);

	return true;
}

///
/// Callback function for the cluster node scan. Passed to `aerospike_scan_node()`.
///
/// @param val   The record to be processed. `NULL` indicates scan completion.
/// @param cont  The user-specified context passed to `aerospike_scan_node()`.
///
/// @result      `false` to abort the scan, `true` to keep going.
///
static bool
scan_callback(const as_val *val, void *cont)
{
	per_node_context *pnc = cont;

	if (val == NULL) {
		if (verbose) {
			ver("Received scan end marker");
		}

		return false;
	}

	// The client reports a scan its callback stopped as complete, so the
	// stop is recorded here.
	if (! scan_record(pnc, val)) {
		atomic_store(&pnc->failed, true);
		return false;
	}

	return true;
}

// What --recheck's batch reads and checks need.
typedef struct recheck_ctx_s {
	per_node_context *pnc;
	as_policy_batch policy;
} recheck_ctx;

static as_status
recheck_read(void *udata, as_error *ae, as_batch_records *batch)
{
	recheck_ctx *c = udata;

	return aerospike_batch_read(c->pnc->conf->as, ae, &c->policy, batch);
}

static bool
recheck_check(void *udata, as_record *rec)
{
	recheck_ctx *c = udata;

	return check_record(c->pnc, rec);
}

///
/// Reads one --recheck job's records by digest, in batches of at most
/// RECHECK_BATCH, and checks each as a scanned record is checked. With
/// --records-per-second, the reads of this job are paced to its share.
///
/// @result  An error if a record couldn't be read, after the job's other
///          records were checked; otherwise AEROSPIKE_OK.
///
static as_status
recheck_batch(per_node_context *pnc, const backup_thread_args *args,
		as_error *ae)
{
	backup_config *conf = pnc->conf;
	recheck_ctx c = { .pnc = pnc };

	as_policy_batch_init(&c.policy);
	// The list and map bins come as their stored bytes, as a scan's do.
	c.policy.deserialize = false;
	c.policy.concurrent = true;
	c.policy.base.socket_timeout = conf->policy->base.socket_timeout;
	c.policy.base.total_timeout = 0;

	recheck_job job = {
		.recs = (const recheck_rec *)conf->recheck_v.list + args->batch_start,
		.n = args->batch_count,
		.ns = conf->scan->ns,
		.records_per_second = args->records_per_second,
		.read = recheck_read,
		.check = recheck_check,
		.udata = &c,
		.stop = &stop
	};
	recheck_job_result res;

	recheck_run_job(&job, &res);
	atomic_add(&conf->recheck_not_found, res.not_found);
	atomic_add(&conf->recheck_changed, res.changed);

	// An error or an interrupt ends the run, as when a scan's callback stops
	// it.
	if (res.stopped) {
		atomic_store(&pnc->failed, true);
		return AEROSPIKE_OK;
	}

	if (res.not_read != 0) {
		char hex[2 * sizeof(as_digest_value) + 1];

		for (uint32_t i = 0; i < sizeof(as_digest_value); i++) {
			snprintf(hex + 2 * i, 3, "%02x", res.first_digest[i]);
		}

		return as_error_update(ae, res.first_status, "%u of %u records not "
				"read; the first, digest %s: %s", res.not_read, args->batch_count,
				hex, as_error_string(res.first_status));
	}

	return AEROSPIKE_OK;
}

///
/// Main backup worker thread function.
///
///   - Pops a job off the job queue: a partition range, filter or node.
///   - Initializes a per_node_context for it, with the shared output file,
///     backup_thread_args.shared_fd.
///   - Scans it with scan_callback() as the callback and the initialized per_node_context as
///     user-specified context, with the job's share of --max-records and
///     --records-per-second.
///
/// @param cont  The job queue.
///
/// @result      `EXIT_SUCCESS` on success, `EXIT_FAILURE` otherwise.
///
static void *
backup_thread_func(void *cont)
{
	if (verbose) {
		ver("Entering validation thread 0x%" PRIx64, (uint64_t)pthread_self());
	}

	cf_queue *job_queue = cont;
	void *res = (void *)EXIT_FAILURE;
	bool finished = false; // every job was taken
	bool scan_failed = false; // a job's scan failed; the other jobs still run

	while (true) {
		if (stop) {
			if (verbose) {
				ver("Validation thread detected failure");
			}

			break;
		}

		backup_thread_args args;
		int32_t q_res = cf_queue_pop(job_queue, &args, CF_QUEUE_NOWAIT);

		if (q_res == CF_QUEUE_EMPTY) {
			if (verbose) {
				ver("Job queue is empty");
			}

			finished = true;
			res = scan_failed ? (void *)EXIT_FAILURE : (void *)EXIT_SUCCESS;
			break;
		}

		if (q_res != CF_QUEUE_OK) {
			err("Error while picking up validation job");
			break;
		}

		per_node_context pnc;
		memcpy(pnc.node_name, args.node_name, AS_NODE_NAME_SIZE);
		pnc.conf = args.conf;
		pnc.fd = args.shared_fd;
		pnc.rec_count_node = pnc.byte_count_node = 0;
		pnc.cdt_deepest = 0;
		pnc.failed = false;

		if (verbose) {
			ver("Starting validation of %s", args.label);
		}

		as_policy_scan policy = *pnc.conf->policy;

		policy.max_records = args.max_records;
		policy.records_per_second = args.records_per_second;

		as_error ae;
		as_status status;

		if (args.recheck) {
			as_error_reset(&ae);
			status = recheck_batch(&pnc, &args, &ae);
		}
		else if (args.use_partition_filter) {
			status = aerospike_scan_partitions(pnc.conf->as, &ae, &policy,
					pnc.conf->scan, &args.filter, scan_callback, &pnc);
		}
		else {
			status = aerospike_scan_node(pnc.conf->as, &ae, &policy,
					pnc.conf->scan, pnc.node_name, scan_callback, &pnc);
		}

		atomic_max(&pnc.conf->cdt_deepest, pnc.cdt_deepest);

		if (status != AEROSPIKE_OK) {
			if (ae.code == AEROSPIKE_OK) {
				err("Scan of %s aborted", args.label);
			} else {
				err("Error while %s %s - code %d: %s at %s:%d", args.recheck ?
						"reading" : "running the scan of", args.label, ae.code,
						ae.message, ae.file, ae.line);
			}
		}

		// The callback stopped the scan on an error or an interrupt, which
		// ends the run. It logged why.
		if (pnc.failed) {
			break;
		}

		// Not every record of this job was checked, so the run fails, but
		// the other jobs still run.
		if (status != AEROSPIKE_OK) {
			scan_failed = true;
			continue;
		}

		if (verbose) {
			ver("Completed validation of %s, report lines: %" PRIu64 ", size: %"
					PRIu64, args.label, pnc.rec_count_node, pnc.byte_count_node);
		}
	}

	if (! finished) {
		if (verbose) {
			ver("Indicating failure to other threads");
		}

		stop = true;
	}

	if (verbose) {
		ver("Leaving validation thread");
	}

	return res;
}

///
/// Shows the scan's progress: the bar on a terminal, a status line otherwise.
///
static void
show_progress(const progress *p)
{
	char line[PROGRESS_LINE_SZ];

	if (log_tty) {
		struct winsize ws;
		// The terminal can be resized while the scan runs.
		uint32_t cols = ioctl(STDERR_FILENO, TIOCGWINSZ, &ws) == 0 ?
				ws.ws_col : 0;

		progress_bar(line, sizeof(line), p, cols);
		log_bar(line);
		return;
	}

	char ts[REPORT_TIME_SZ];

	report_time(ts);
	progress_status(line, sizeof(line), p, ts);
	log_raw(line);
}

///
/// The scan's progress so far, at the rate given.
///
static progress
current_progress(const backup_config *conf, uint64_t rate)
{
	return (progress){
		.scanned = atomic_load(&conf->rec_count_checked),
		.total = conf->rec_count_estimate,
		.rate = rate,
		.with_findings = atomic_load(&conf->rec_count_reported),
		.output_bytes = atomic_load(&conf->report_bytes)
	};
}

///
/// Main counter thread function. Shows the progress about once a second, at
/// the rate of the last second, until the scan stops.
///
/// @param cont  The arguments for the thread, passed as a counter_thread_args.
///
/// @result      Always `EXIT_SUCCESS`.
///
static void *
counter_thread_func(void *cont)
{
	if (verbose) {
		ver("Entering counter thread 0x%" PRIx64, (uint64_t)pthread_self());
	}

	counter_thread_args *args = (counter_thread_args *)cont;
	backup_config *conf = args->conf;
	cf_clock prev_ms = cf_getms();
	uint64_t prev_recs = atomic_load(&conf->rec_count_checked);

	if (log_tty) {
		progress p = current_progress(conf, 0);

		show_progress(&p);
	}

	while (! stop) {
		// Wake often, so the run ends soon after the scan.
		for (uint32_t i = 0; i < 10 && ! stop; i++) {
			usleep(100 * 1000);
		}

		if (stop) {
			break;
		}

		cf_clock now_ms = cf_getms();
		uint64_t now_recs = atomic_load(&conf->rec_count_checked);
		uint64_t ms = now_ms - prev_ms;
		progress p = current_progress(conf,
				ms == 0 ? 0 : (now_recs - prev_recs) * 1000 / ms);

		prev_ms = now_ms;
		prev_recs = now_recs;
		show_progress(&p);
	}

	if (verbose) {
		ver("Leaving counter thread");
	}

	return (void *)EXIT_SUCCESS;
}

///
/// Ends the progress and shows the summary: the final bar and the tables on a
/// terminal, and the summary line otherwise. Call it after the worker threads
/// and the counter thread finished.
///
/// @param conf         The run's configuration and counts.
/// @param node_count   The nodes scanned.
/// @param completed    The scan checked every record in scope.
/// @param ms           The scan's duration.
/// @param exit_reason  Why a --fail-on option sets the exit code, or "".
///
static void
print_summary(const backup_config *conf, uint32_t node_count, bool completed,
		uint64_t ms, const char *exit_reason)
{
	run_summary sum;

	summary_init(&sum, conf, node_count);

	if (! log_tty) {
		char ts[REPORT_TIME_SZ];

		report_time(ts);

		char *line = summary_json(&sum, ts);

		log_raw(line);
		free(line);

		if (verbose && exit_reason[0] != 0) {
			ver("%s", exit_reason);
		}

		return;
	}

	progress p = current_progress(conf,
			ms == 0 ? 0 : sum.records_scanned * 1000 / ms);

	p.done = completed;
	show_progress(&p);
	log_bar_end();

	char *text = summary_text(&sum);
	size_t len = strlen(text);

	// log_raw() adds the last line feed, and the blank line sets the tables
	// apart from the bar.
	if (len != 0 && text[len - 1] == '\n') {
		text[len - 1] = 0;
	}

	log_raw("");
	log_raw(text);
	free(text);

	if (exit_reason[0] != 0) {
		log_raw("");
		log_raw(exit_reason);
	}
}

///
/// Tests whether the given output file exists.
///
/// @param file_path  The path of the output file.
/// @param clear      What to do, if the file already exists. `true` to remove it, `false` to report
///                   back an error.
///
/// @result           `true`, if successful.
///
static bool
clean_output_file(const char *file_path, bool clear)
{
	if (verbose) {
		ver("Checking output file %s", file_path);
	}

	if (strcmp(file_path, "-") == 0) {
		return true;
	}

	if (! output_path_ok(file_path)) {
		return false;
	}

	struct stat buf;

	if (stat(file_path, &buf) < 0) {
		if (errno == ENOENT) {
			return true;
		}

		err_code("Error while checking output file %s", file_path);
		return false;
	}

	if (!clear) {
		err("Output file %s already exists; use -r to remove", file_path);
		return false;
	}

	if (remove(file_path) < 0) {
		err_code("Error while removing existing output file %s", file_path);
		return false;
	}

	return true;
}

/*
 * Sort partition ranges and detect overlap.
 */
static bool
sort_partition_filters(as_vector *partition_filters)
{
	// Use insertion sort because ranges will likely already be in sorted order.
	as_partition_filter* list = (as_partition_filter*)partition_filters->list;
	int size = (int)partition_filters->size;
	int i, j;
	as_partition_filter key;

	for (i = 1; i < size; i++) {
		key = list[i];
		j = i - 1;

		while (j >= 0 && list[j].begin > key.begin) {
			list[j + 1] = list[j];
			j = j - 1;
		}
		list[j + 1] = key;
	}

	// Check for overlap.
	for (i = 1; i < size; i++) {
		as_partition_filter* prev = &list[i - 1];

		if (prev->begin + prev->count > list[i].begin) {
			return false;  // overlap
		}
	}

	return true; // no overlap
}

/*
 * Parse partition range string in format.
 *
 *  range: <begin partition>[-<partition count>]
 *  begin partition: 0 - 4095
 *  partition count: 1 - 4096  Default: 1
 *
 * Example: 1000-10
 */
static bool
parse_partition_range(char *str, as_partition_filter *range)
{
	char *p = strchr(str, '-');
	uint64_t begin = 0;
	uint64_t count = 1;
	bool rv = false;

	if (p != NULL) {
		*p++ = 0;
	}

	if (better_atoi(str, &begin) && begin < N_PARTITIONS) {
		if (p != NULL) {
			rv = better_atoi(p, &count) && count >= 1 &&
					count <= N_PARTITIONS - begin;
		}
		else {
			rv = true;
		}
	}

	if (rv) {
		as_partition_filter_set_range(range, (uint32_t)begin, (uint32_t)count);
		return true;
	}

	// Restore dash.
	if (p) {
		p--;
		*p = '-';
	}

	return false;
}

/*
 * Parse digest string in base64 format.
 *
 * Example: EjRWeJq83vEjRRI0VniavN7xI0U=
 */
static bool
parse_digest(const char* str, as_partition_filter* filter)
{
	uint32_t len = (uint32_t)strlen(str);
	uint8_t* bytes = (uint8_t*)alloca(cf_b64_decoded_buf_size(len));
	uint32_t size;
	uint32_t partition_id;

	if (! cf_b64_validate_and_decode(str, len, bytes, &size)) {
		return false;
	}

	if (size != sizeof(as_digest_value)) {
		return false;
	}

	// Only for sorting the filters and checking them for overlap: the client
	// computes the partition from the digest itself.
	partition_id = as_partition_getid(bytes, N_PARTITIONS);
	as_partition_filter_set_id(filter, partition_id);
	memcpy(filter->digest.value, bytes, size);
	filter->digest.init = true;

	return true;
}

/*
 * Parse partition list string filters.
 *
 *	Format: <filter1>[,<filter2>][,...]
 *  filter: <begin partition>[-<partition count>]|<digest>
 *  begin partition: 0-4095
 *  partition count: 1-4096 Default: 1
 *  digest: base64 encoded string.
 *         This digest only includes records within the digest's partition,
 *         while the --after-digest argument includes both the digest's
 *         partition and every partition after the digest's partition.
 *
 * Example: 0-1000,1000-1000,2222,EjRWeJq83vEjRRI0VniavN7xI0U=
 */
static bool
parse_partition_list(const char* partition_str, as_vector* filters_v)
{
	if (partition_str[0] == 0) {
		err("Empty partition list");
		return false;
	}

	// Split a copy, so the errors can quote the whole list.
	char* clone = safe_strdup(partition_str);
	as_vector f_strs_v;

	as_vector_inita(&f_strs_v, sizeof(char*), 100);
	split_string(clone, ',', true, &f_strs_v);
	as_vector_init(filters_v, sizeof(as_partition_filter), f_strs_v.size);

	as_partition_filter filter;

	for (uint32_t i = 0; i < f_strs_v.size; i++) {
		char* str = as_vector_get_ptr(&f_strs_v, i);

		if (parse_partition_range(str, &filter) || parse_digest(str, &filter)) {
			as_vector_append(filters_v, &filter);
		}
		else {
			err("Invalid partition filter '%s'", str);
			err("format: <filter1>[,<filter2>][,...]");
			err("filter: <begin partition>[-<partition count>]|<digest>");
			err("begin partition: 0-4095");
			err("partition count: 1-4096 Default: 1");
			err("digest: base64 encoded string");
			as_vector_destroy(&f_strs_v);
			cf_free(clone);

			return false;
		}
	}

	as_vector_destroy(&f_strs_v);
	cf_free(clone);

	if (! sort_partition_filters(filters_v)) {
		err("Range overlap in partition list '%.*s%s'",
				err_name_len(partition_str), partition_str,
				err_name_more(partition_str));
		return false;
	}

	return true;
}

///
/// Parses a `host:port[,host:port[,...]]` string of (IP address, port) or `host:tls_name:port[,host:tls_name:port[,...]]` string of (IP address, tls_name, port) pairs into an
/// array of node_spec. tls_name being optional.
///
/// @param node_list     The string to be parsed.
/// @param node_specs    The created array of node_spec.
/// @param n_node_specs  The number of elements in the created array.
///
/// @result              `true`, if successful.
///
static bool
parse_node_list(char *node_list, node_spec **node_specs, uint32_t *n_node_specs)
{
	bool res = false;
	char *clone = safe_strdup(node_list);

	// also allow ";" (remain backwards compatible)
	for (size_t i = 0; node_list[i] != 0; ++i) {
		if (node_list[i] == ';') {
			node_list[i] = ',';
		}
	}

	as_vector node_vec;
	as_vector_inita(&node_vec, sizeof (void *), 25);

	if (node_list[0] == 0) {
		err("Empty node list");
		goto cleanup1;
	}

	split_string(node_list, ',', true, &node_vec);

	*n_node_specs = node_vec.size;
	*node_specs = safe_malloc(sizeof (node_spec) * node_vec.size);
	for (uint32_t i = 0; i < *n_node_specs; i++) {
		(*node_specs)[i].tls_name_str = NULL;
	}

	for (uint32_t i = 0; i < node_vec.size; ++i) {
		char *node_str = as_vector_get_ptr(&node_vec, i);
		sa_family_t family;
		char *colon;

		if (node_str[0] == '[') {
			family = AF_INET6;
			char *closing = strchr(node_str, ']');

			if (closing == NULL) {
				err("Invalid node list %s (missing \"]\"", clone);
				goto cleanup1;
			}

			if (closing[1] != ':') {
				err("Invalid node list %s (missing \":\")", clone);
				goto cleanup1;
			}

			colon = closing + 1;
		} else {
			family = AF_INET;
			colon = strchr(node_str, ':');

			if (colon == NULL) {
				err("Invalid node list %s (missing \":\")", clone);
				goto cleanup1;
			}
		}

		size_t length = (size_t)(colon - node_str);

		if (family == AF_INET6) {
			++node_str;
			length -= 2;
		}

		if (length == 0 || length > IP_ADDR_SIZE - 1) {
			err("Invalid node list %s (invalid IP address)", clone);
			goto cleanup2;
		}

		char ip_addr[IP_ADDR_SIZE];
		memcpy(ip_addr, node_str, length);
		ip_addr[length] = 0;

		union {
			struct in_addr v4;
			struct in6_addr v6;
		} ver;

		if (inet_pton(family, ip_addr, &ver) <= 0) {
			err("Invalid node list %s (invalid IP address %s)", clone, ip_addr);
			goto cleanup2;
		}

		uint64_t tmp;
		
		if (family == AF_INET6) {
			length = length + 1;
		}

		char *new_colon;
		new_colon = strchr(node_str + length + 1, ':');

		if (new_colon != NULL) {
			node_str = node_str + length + 1;
			length = (size_t)(new_colon - node_str);

			// On the heap: a TLS name from a config file can be megabytes
			// long.
			(*node_specs)[i].tls_name_str = safe_malloc(length + 1);
			memcpy((*node_specs)[i].tls_name_str, node_str, length);
			(*node_specs)[i].tls_name_str[length] = '\0';

			colon = new_colon;
		}

		if (!better_atoi(colon + 1, &tmp) || tmp < 1 || tmp > 65535) {
			err("Invalid node list %s (invalid port value %s)", clone, colon + 1);
			goto cleanup2;
		}

		memcpy((*node_specs)[i].addr_string, ip_addr, IP_ADDR_SIZE);
		(*node_specs)[i].family = family;
		memcpy(&(*node_specs)[i].ver, &ver, sizeof ver);
		(*node_specs)[i].port = htons((in_port_t)tmp);
	}

	res = true;
	goto cleanup1;

cleanup2:
	for (uint32_t i = 0; i < *n_node_specs; i++) {
		cf_free((*node_specs)[i].tls_name_str);
		(*node_specs)[i].tls_name_str = NULL;
	}
	cf_free(*node_specs);
	*node_specs = NULL;
	*n_node_specs = 0;

cleanup1:
	as_vector_destroy(&node_vec);
	cf_free(clone);
	return res;
}

///
/// The host string for a node of --node-list, as --host takes it: the address, an IPv6 one in
/// brackets, and its TLS name if it has one. The caller frees it with cf_free().
///
static char *
node_spec_host(const node_spec *spec)
{
	bool v6 = spec->family == AF_INET6;
	const char *tls_name = spec->tls_name_str != NULL ? spec->tls_name_str : "";
	size_t size = strlen(spec->addr_string) + strlen(tls_name) + sizeof("[]:");
	char *host = safe_malloc(size);

	snprintf(host, size, "%s%s%s%s%s", v6 ? "[" : "", spec->addr_string,
			v6 ? "]" : "", tls_name[0] != 0 ? ":" : "", tls_name);
	return host;
}

///
/// Parses a `bin-name[,bin-name[,...]]` string of bin names and initializes a scan from it.
///
/// @param bin_list  The string to be parsed.
/// @param scan      The scan to be initialized.
///
/// @result          `true`, if successful.
///
static bool
init_scan_bins(char *bin_list, as_scan *scan)
{
	bool res = false;
	char *clone = safe_strdup(bin_list);
	as_vector bin_vec;
	as_vector_inita(&bin_vec, sizeof (void *), 25);

	if (bin_list[0] == 0) {
		err("Empty bin list");
		goto cleanup1;
	}

	split_string(bin_list, ',', true, &bin_vec);

	as_scan_select_init(scan, (uint16_t)bin_vec.size);

	for (uint32_t i = 0; i < bin_vec.size; ++i) {
		if (!as_scan_select(scan, as_vector_get_ptr(&bin_vec, i))) {
			err("Error while selecting bin %s", (char *)as_vector_get_ptr(&bin_vec, i));
			goto cleanup1;
		}
	}

	res = true;

cleanup1:
	as_vector_destroy(&bin_vec);
	cf_free(clone);
	return res;
}

///
/// The callback passed to get_info() to parse the namespace object count and replication factor.
///
/// @param context_  The ns_count_context for the parsed result.
/// @param key       The key of the current key-value pair.
/// @param value     The corresponding value.
///
/// @result          `true`, if successful.
///
static bool
ns_count_callback(void *context_, const char *key, const char *value)
{
	ns_count_context *context = (ns_count_context *)context_;
	uint64_t tmp;

	if (strcmp(key, "objects") == 0) {
		if (!better_atoi(value, &tmp)) {
			err("Invalid object count %s", value);
			return false;
		}

		context->count = tmp;
		return true;
	}

	if (strcmp(key, "repl-factor") == 0 ||
			strcmp(key, "effective_replication_factor") == 0) {
		if (! better_atoi(value, &tmp) || tmp == 0 || tmp > 100) {
			err("Invalid replication factor %s", value);
			return false;
		}

		context->factor = (uint32_t)tmp;
		return true;
	}

	return true;
}

///
/// The callback passed to get_info() to parse the set object count.
///
/// @param context_  The set_count_context for the parsed result.
/// @param key       The key of the current key-value pair. Not used.
/// @param value     A string of the form "<k1>=<v1>[:<k2>=<v2>[:...]]".
///
/// @result          `true`, if successful.
///
static bool
set_count_callback(void *context_, const char *key_, const char *value_)
{
	(void)key_;
	set_count_context *context = (set_count_context *)context_;
	bool res = false;

	// The server sends a trailing semicolon, which results in an empty last string. Skip it.
	if (value_[0] == 0) {
		res = true;
		goto cleanup0;
	}

	char *info = safe_strdup(value_);
	as_vector info_vec;
	as_vector_inita(&info_vec, sizeof (void *), 25);
	split_string(info, ':', false, &info_vec);

	bool match = true;
	uint64_t count = 0;

	for (uint32_t i = 0; i < info_vec.size; ++i) {
		char *key = as_vector_get_ptr(&info_vec, i);
		char *equals = strchr(key, '=');

		if (equals == NULL) {
			err("Invalid info string %s (missing \"=\")", value_);
			goto cleanup1;
		}

		*equals = 0;
		char *value = equals + 1;

		if ((strcmp(key, "ns_name") == 0 || strcmp(key, "ns") == 0) &&
				strcmp(value, context->ns) != 0) {
			match = false;
		}

		if ((strcmp(key, "set_name") == 0 || strcmp(key, "set") == 0) &&
				! set_list_has(context->sets, value)) {
			match = false;
		}

		if ((strcmp(key, "n_objects") == 0 || strcmp(key, "objects") == 0) &&
				!better_atoi(value, &count)) {
			err("Invalid object count %s", value);
			goto cleanup1;
		}
	}

	if (match) {
		context->count += count;
	}

	res = true;

cleanup1:
	as_vector_destroy(&info_vec);
	cf_free(info);

cleanup0:
	return res;
}

///
/// Retrieves the total number of objects stored in the given namespace on the given nodes.
///
/// Queries each cluster node individually, sums up the reported numbers, and then divides by the
/// replication count.
///
/// @param as            The Aerospike client instance.
/// @param namespace     The namespace that we are interested in.
/// @param sets          The sets that we are interested in, or none for all.
/// @param node_names    The array of node IDs of the cluster nodes to be queried.
/// @param n_node_names  The number of elements in the node ID array.
/// @param obj_count     The number of objects.
///
/// @result              `true`, if successful.
///
static bool
get_object_count(aerospike *as, const char *namespace, const as_vector *sets,
		char (*node_names)[][AS_NODE_NAME_SIZE], uint32_t n_node_names,
		uint64_t *obj_count)
{
	if (verbose) {
		ver("Getting cluster object count");
	}

	*obj_count = 0;

	size_t value_size = sizeof "namespace/" - 1 + strlen(namespace) + 1;
	char value[value_size];
	snprintf(value, value_size, "namespace/%s", namespace);
	if (verbose) {
		ver("%-20s%-15s%-15s", "Node ID", "Objects", "Replication");
	}

	ns_count_context ns_context = { 0, 0 };

	for (uint32_t i = 0; i < n_node_names; ++i) {
		if (verbose) {
			ver("Getting object count for node %s", (*node_names)[i]);
		}

		if (! get_info(as, value, (*node_names)[i], &ns_context,
				ns_count_callback, true)) {
			err("Error while getting namespace object count for node %s", (*node_names)[i]);
			return false;
		}

		if (ns_context.factor == 0) {
			err("Invalid namespace %s", namespace);
			return false;
		}

		uint64_t count;

		if (sets->size == 0) {
			count =  ns_context.count;
		} else {
			set_count_context set_context = { namespace, sets, 0 };

			if (! get_info(as, "sets", (*node_names)[i], &set_context,
					set_count_callback, false)) {
				err("Error while getting set object count for node %s", (*node_names)[i]);
				return false;
			}

			count = set_context.count;
		}

		if (verbose) {
			ver("%-20s%-15" PRIu64 "%-15d", (*node_names)[i], count,
					ns_context.factor);
		}

		*obj_count += count;
	}

	*obj_count /= ns_context.factor;
	return true;
}

///
/// Signal handler for `SIGINT` and `SIGTERM`.
///
/// @param sig  The signal number.
///
static void
sig_hand(int32_t sig)
{
	(void)sig;
	stop = true;

	// err() takes the log lock, which this thread may hold in the middle of a
	// blocked write to stderr. write() takes no lock.
	static const char msg[] = "### Validation interrupted ###\n";
	ssize_t rv = write(STDERR_FILENO, msg, sizeof(msg) - 1);

	(void)rv;
}

///
/// Joins a thread and expects it to exit within a reasonable amount of time after `stop` was
/// set to abort all threads.
///
/// @param thread      The thread to be joined.
/// @param thread_res  The joined thread's return value.
///
/// @result            `ETIMEDOUT` on a timeout, otherwise the same as `pthread_join()`.
///
static int32_t
safe_join(pthread_t thread, void **thread_res)
{
	if (verbose) {
		ver("Joining thread 0x%" PRIx64, (uint64_t)thread);
	}

	int32_t since_stop = 0;

	while (true) {
#if !defined __APPLE__
		time_t deadline = time(NULL) + 5;
		struct timespec ts = { deadline, 0 };
		int32_t res = pthread_timedjoin_np(thread, thread_res, &ts);
#else
		int32_t res = pthread_join(thread, thread_res);
#endif

		if (res == 0 || res != ETIMEDOUT) {
			return res;
		}

		if (!stop) {
			continue;
		}

		if (verbose) {
			ver("Expecting thread 0x%" PRIx64 " to finish (%d)", (uint64_t)thread, since_stop);
		}

		if (++since_stop >= 4) {
			err("Stuck thread detected");
			errno = ETIMEDOUT;
			return ETIMEDOUT;
		}
	}
}

///
/// Print the tool's version information.
///
static void
print_version(void)
{
	// The last "-" field names the build (rc1, the commit sha).
	const char *build = strrchr(TOOL_VERSION, '-');

	fprintf(stdout, "Aerospike Validation Utility\n");
	fprintf(stdout, "Version %.*s\n", (int)strcspn(TOOL_VERSION, "-"), TOOL_VERSION);

	if (build != NULL) {
		fprintf(stdout, "Build %s\n", build + 1);
	}

	fprintf(stdout, "C Client Version %s\n", aerospike_client_version);
	fprintf(stdout, "Copyright 2015-2026 Aerospike. All rights reserved.\n");
}

///
/// Displays usage information.
///
/// @param name  The actual name of the binary.
///
static void
usage(const char *name)
{
	fprintf(stderr, "Usage: %s [OPTIONS]\n", name);
	fprintf(stderr, "------------------------------------------------------------------------------");
	fprintf(stderr, "\n");
	fprintf(stderr, " -V, --version        Print ASVALIDATION version information.\n");
	fprintf(stderr, " -Z, --usage          Display this message.\n\n");
	fprintf(stderr, " -v, --verbose        Enable verbose output. Default: disabled\n");
	fprintf(stderr, " -r, --remove-files\n");
	fprintf(stderr, "                      Remove an existing output file.\n");
	fprintf(stderr, "                      NOT allowed in configuration file\n");

	fprintf(stderr, " --cdt-fix-ordered-list-unique\n");
	fprintf(stderr, "                      Fix ordered lists stored out of order or with\n");
	fprintf(stderr, "                      duplicates, and remove padding from lists.\n");
	fprintf(stderr, " --no-cdt-check-map-keys\n");
	fprintf(stderr, "                      Skip the check of map keys that Aerospike Database\n");
	fprintf(stderr, "                      7.1 and later refuse.\n");
	fprintf(stderr, " --cdt-check-depth-only\n");
	fprintf(stderr, "                      Only check list/map nesting depth and map keys,\n");
	fprintf(stderr, "                      plus the vector checks, skipping the order,\n");
	fprintf(stderr, "                      duplicate key and padding checks. Records with\n");
	fprintf(stderr, "                      vector findings go in the report. Cannot be\n");
	fprintf(stderr, "                      used with --cdt-fix-ordered-list-unique or\n");
	fprintf(stderr, "                      --language-blob-fix.\n");
	fprintf(stderr, " --fail-on-cdt-depth\n");
	fprintf(stderr, "                      Exit with code %d if any list/map is nested\n",
			EXIT_CDT_DEPTH);
	fprintf(stderr, "                      deeper than the limit.\n");
	fprintf(stderr, " --vector-fix\n");
	fprintf(stderr, "                      Rewrite what server 8.2.1+ refuses as a vector:\n");
	fprintf(stderr, "                      a malformed bin of particle type 16 becomes a\n");
	fprintf(stderr, "                      blob with the same bytes, and bytes with subtype\n");
	fprintf(stderr, "                      16 in a list/map become subtype 4 (blob). Only\n");
	fprintf(stderr, "                      those bins are written, with a generation check.\n");
	fprintf(stderr, "                      Valid vector bins are left alone. Vector bytes in\n");
	fprintf(stderr, "                      a map key or an ordered list are not changed and\n");
	fprintf(stderr, "                      count as fix failed.\n");
	fprintf(stderr, " --language-blob-fix\n");
	fprintf(stderr, "                      Rewrite language-specific blobs, which old clients\n");
	fprintf(stderr, "                      stored with particle types 7 (Java) to 12 (Erlang),\n");
	fprintf(stderr, "                      as blobs with the same bytes, as bins and inside\n");
	fprintf(stderr, "                      lists/maps, as --vector-fix does. Ones in a map key\n");
	fprintf(stderr, "                      or an ordered list are not changed and count as fix\n");
	fprintf(stderr, "                      failed. Cannot be used with --cdt-check-depth-only or\n");
	fprintf(stderr, "                      --vector-check-only.\n");
	fprintf(stderr, " --vector-check-only\n");
	fprintf(stderr, "                      Only run the vector checks and the depth check\n");
	fprintf(stderr, "                      that shares their walk. Cannot be used with\n");
	fprintf(stderr, "                      --cdt-check-depth-only,\n");
	fprintf(stderr, "                      --cdt-fix-ordered-list-unique or\n");
	fprintf(stderr, "                      --language-blob-fix.\n");
	fprintf(stderr, " --fail-on-vector\n");
	fprintf(stderr, "                      Exit with code %d if any bin is a malformed vector\n",
			EXIT_VECTOR);
	fprintf(stderr, "                      or a list/map holds vector bytes. With\n");
	fprintf(stderr, "                      --vector-fix, only those left unfixed count. Exit\n");
	fprintf(stderr, "                      code %d from --fail-on-cdt-depth takes precedence.\n",
			EXIT_CDT_DEPTH);
	fprintf(stderr, " --fail-on-invalid-keys\n");
	fprintf(stderr, "                      Exit with code %d if any map key is one Aerospike\n",
			EXIT_INVALID_KEYS);
	fprintf(stderr, "                      Database 7.1 and later refuse: anything but an\n");
	fprintf(stderr, "                      integer, a string or a generic blob.\n");
	fprintf(stderr, "                      Exit codes %d and %d take precedence. Cannot be used\n",
			EXIT_CDT_DEPTH, EXIT_VECTOR);
	fprintf(stderr, "                      with --no-cdt-check-map-keys or --vector-check-only.\n");

	fprintf(stderr, "\n");
	fprintf(stderr, "Configuration File Allowed Options\n");
	fprintf(stderr, "----------------------------------\n\n");

	fprintf(stderr, "[cluster]\n");
	fprintf(stderr, " -h HOST, --host=HOST\n");
	fprintf(stderr, "                      HOST is \"<host1>[:<tlsname1>][:<port1>],...\" \n");
	fprintf(stderr, "                      Server seed hostnames or IP addresses. The tlsname is \n");
	fprintf(stderr, "                      only used when connecting with a secure TLS enabled \n");
	fprintf(stderr, "                      server. Default: 127.0.0.1:3000\n");
	fprintf(stderr, "                      Examples:\n");
	fprintf(stderr, "                        host1\n");
	fprintf(stderr, "                        host1:3000,host2:3000\n");
	fprintf(stderr, "                        192.168.1.10:cert1:3000,192.168.1.20:cert2:3000\n");
	fprintf(stderr, " -S, --services-alternate\n");
	fprintf(stderr, "                      Use to connect to alternate access address when the \n");
	fprintf(stderr, "                      cluster's nodes publish IP addresses through access-address \n");
	fprintf(stderr, "                      which are not accessible over WAN and alternate IP addresses \n");
	fprintf(stderr, "                      accessible over WAN through alternate-access-address. Default: false.\n");
	fprintf(stderr, "                      Exits with code 1 when the node it connects to has no\n");
	fprintf(stderr, "                      alternate-access-address.\n");
	fprintf(stderr, " -p PORT, --port=PORT Server default port. Default: 3000\n");
	fprintf(stderr, " -U USER, --user=USER User name used to authenticate with cluster. Default: none\n");
	fprintf(stderr, " -P, --password\n");
	fprintf(stderr, "                      Password used to authenticate with cluster. Default: none\n");
	fprintf(stderr, "                      It can be one of the following:\n"
                    "                      1) Environment variable: 'env:<VAR>'\n"
                    "                      2) The same, base64-encoded: 'env-b64:<VAR>'\n"
                    "                      3) Base64-encoded value: 'b64:<BASE64>', which other users\n"
                    "                         can see and decode\n"
                    "                      4) File: 'file:<PATH>', its contents without the line\n"
                    "                         end at its end\n"
                    "                      5) Aerospike Secret Agent: 'secrets:[<RESOURCE>:]<KEY>'\n"
                    "                      6) String: 'PASSWORD', which other users can see\n"
                    "                      A password that starts with one of these prefixes must\n"
                    "                      be given as 'b64:'. At most 63 bytes.\n");
	fprintf(stderr, "                      User will be prompted on command line if -P specified and no\n");
	fprintf(stderr, "                      password is given.\n");
	fprintf(stderr, " -A, --auth\n");
	fprintf(stderr, "                      Set authentication mode when user/password is defined. Modes are\n");
	fprintf(stderr, "                      (INTERNAL, EXTERNAL, EXTERNAL_INSECURE, PKI) and the default is INTERNAL.\n");
	fprintf(stderr, "                      This mode must be set EXTERNAL when using LDAP\n");
	fprintf(stderr, " --tls-enable         Enable TLS on connections. By default TLS is disabled.\n");
	// Deprecated
	//fprintf(stderr, " --tls-encrypt-only   Disable TLS certificate verification.\n");
	fprintf(stderr, " --tls-cafile=TLS_CAFILE\n");
	fprintf(stderr, "                      Path to a trusted CA certificate file.\n");
	fprintf(stderr, " --tls-capath=TLS_CAPATH\n");
	fprintf(stderr, "                      Path to a directory of trusted CA certificates.\n");
	fprintf(stderr, " --tls-protocols=TLS_PROTOCOLS\n");
	fprintf(stderr, "                      The TLS versions to use: TLSv1, TLSv1.1, TLSv1.2, TLSv1.3\n"
                    "                      or all, each with an optional + or -, separated by spaces\n"
                    "                      or commas. TLSv1 and TLSv1.1 are deprecated.\n"
                    "                      Default: '-all +TLSv1.2 +TLSv1.3'\n");
	fprintf(stderr, " --tls-cipher-suite=TLS_CIPHER_SUITE\n");
	fprintf(stderr, "                      The ciphers to use, separated by colons: TLS 1.2 ciphers\n"
                    "                      in OpenSSL's cipher list format, and TLS 1.3 suites by\n"
                    "                      name, such as TLS_AES_256_GCM_SHA384. If it names no\n"
                    "                      TLS 1.3 suite, TLS 1.3 connections use OpenSSL's default\n"
                    "                      suites; --tls-protocols=TLSv1.2 turns TLS 1.3 off.\n");
	fprintf(stderr, " --tls-keyfile=TLS_KEYFILE\n");
	fprintf(stderr, "                      Path to the key for mutual authentication (if\n"
                    "                      Aerospike Cluster is supporting it).\n");
	fprintf(stderr, " --tls-keyfile-password=TLS_KEYFILE_PASSWORD\n");
	fprintf(stderr, "                      Password to load protected tls-keyfile.\n"
                    "                      It can be one of the following:\n"
                    "                      1) Environment variable: 'env:<VAR>'\n"
                    "                      2) The same, base64-encoded: 'env-b64:<VAR>'\n"
                    "                      3) Base64-encoded value: 'b64:<BASE64>', which other users\n"
                    "                         can see and decode\n"
                    "                      4) File: 'file:<PATH>', its first line\n"
                    "                      5) Aerospike Secret Agent: 'secrets:[<RESOURCE>:]<KEY>'\n"
                    "                      6) String: 'PASSWORD', which other users can see\n"
                    "                      A password that starts with one of these prefixes must\n"
                    "                      be given as 'b64:'. At most 1024 bytes.\n"
                    "                      Default: none\n"
                    "                      User will be prompted on command line if --tls-keyfile-password\n"
                    "                      specified and no password is given.\n");
	fprintf(stderr, " --tls-certfile=TLS_CERTFILE\n");
	fprintf(stderr, "                      Path to the chain file for mutual authentication (if\n"
                    "                      Aerospike Cluster is supporting it).\n");
	fprintf(stderr, " --tls-cert-blacklist <path>\n");
	fprintf(stderr, "                      Path to a certificate blacklist file. The file should\n"
                    "                      contain one line for each blacklisted certificate.\n"
                    "                      Each line starts with the certificate serial number\n"
                    "                      expressed in hex. Each entry may optionally specify\n"
                    "                      the issuer name of the certificate (serial numbers are\n"
                    "                      only required to be unique per issuer).Example:\n"
                    "                      867EC87482B2\n"
                    "                      /C=US/ST=CA/O=Acme/OU=Engineering/CN=TestChainCA\n");

	fprintf(stderr, " --tls-crl-check      Enable CRL checking for leaf certificate. An error\n"
                	"                      occurs if a valid CRL files cannot be found in\n"
                    "                      tls_capath.\n");
	fprintf(stderr, " --tls-crl-checkall   Enable CRL checking for entire certificate chain. An\n"
                	"                      error occurs if a valid CRL files cannot be found in\n"
                    "                      tls_capath.\n");
	fprintf(stderr, " --tls-name=TLS_NAME\n");
	fprintf(stderr, "                      The TLS name of each host that doesn't give one in\n"
                    "                      --host.\n");
	fprintf(stderr, " --tls-log-session-info\n");
	fprintf(stderr, "                      Log TLS session information for each connection.\n");

	fprintf(stderr, "\n[secret-agent]\n");
	fprintf(stderr, " --sa-address=HOST[:PORT]\n");
	fprintf(stderr, "                      The Aerospike Secret Agent to get 'secrets:' passwords\n"
                    "                      from. An IPv6 address with a port goes in brackets.\n"
                    "                      Default: %s:%s\n", SA_DEFAULT_HOST, SA_DEFAULT_PORT);
	fprintf(stderr, " --sa-port=PORT       Its port, over one in --sa-address.\n");
	fprintf(stderr, " --sa-timeout=MS      How long to wait for it, in milliseconds. Default: %d\n",
			SA_DEFAULT_TIMEOUT_MS);
	fprintf(stderr, " --sa-ca-file=PATH    The CA certificate file to check its certificate with.\n"
                    "                      Connects to it with TLS. Default: no TLS\n");

	fprintf(stderr, "\n[asvalidation]\n");
	fprintf(stderr, "  -n, --namespace <namespace>\n");
	fprintf(stderr, "                      The namespace to be validated. Required.\n");
	fprintf(stderr, "  -s, --set <set 1>[,<set 2>[,...]]\n");
	fprintf(stderr, "                      The sets to be validated. Default: all sets.\n");
	fprintf(stderr, "                      More than one set needs server 5.2 or later.\n");
	fprintf(stderr, "  -o, --output-file <file>\n");
	fprintf(stderr, "                      The findings report: one JSON line for each record\n");
	fprintf(stderr, "                      with a finding. Use - for stdout. Required.\n");
	fprintf(stderr, "  --include-bin-data\n");
	fprintf(stderr, "                      Add each reported bin's bytes, as read before any\n");
	fprintf(stderr, "                      fix, to the report, base64-encoded.\n");
	fprintf(stderr, "  -L, --records-per-second <rps>\n");
	fprintf(stderr, "                      Limit returned records per second (rps) rate for each server.\n");
	fprintf(stderr, "                      With --recheck, the records read from the whole cluster.\n");
	fprintf(stderr, "                      Do not apply rps limit if records-per-second is zero.\n");
	fprintf(stderr, "                      Default: 0.\n");
	fprintf(stderr, "  -B, --bin-list <bin 1>[,<bin 2>[,...]]\n");
	fprintf(stderr, "                      Only include the given bins in the validation.\n");
	fprintf(stderr, "                      Default: include all bins.\n");
	fprintf(stderr, "  -w, --parallel <n>\n");
	fprintf(stderr, "                      How many scans run at once. With --node-list, the\n");
	fprintf(stderr, "                      number of nodes. Default: 10. Otherwise, the\n");
	fprintf(stderr, "                      partitions split into this many ranges, or the\n");
	fprintf(stderr, "                      --partition-list filters, each scan reading from\n");
	fprintf(stderr, "                      every node at once, so each node serves this many\n");
	fprintf(stderr, "                      scans. Default: 1. --records-per-second is divided\n");
	fprintf(stderr, "                      among them. At most 256 divided by the number of\n");
	fprintf(stderr, "                      nodes run at once: all up to 8 on 32 nodes, and\n");
	fprintf(stderr, "                      fewer past that, with a warning. With --recheck,\n");
	fprintf(stderr, "                      the number of batches read at once.\n");
	fprintf(stderr, "  --prefer-racks <rack id 1>[,<rack id 2>[,...]]\n");
	fprintf(stderr, "                      Read each partition from a node on these racks,\n");
	fprintf(stderr, "                      in this order of preference, when one holds it.\n");
	fprintf(stderr, "                      Cannot be used with --node-list.\n");
	fprintf(stderr, "  --recheck <file>\n");
	fprintf(stderr, "                      Read the records a findings report names, by digest,\n");
	fprintf(stderr, "                      instead of scanning, and check and fix them as a scan\n");
	fprintf(stderr, "                      would. - reads the report from stdin. Cannot be used\n");
	fprintf(stderr, "                      with -s, -X, -l, -B, --max-records or --prefer-racks.\n");
	fprintf(stderr, "                      NOT allowed in configuration file\n");
	fprintf(stderr, "  --max-records <n>\n");
	fprintf(stderr, "                      Check at most about n records, divided among the\n");
	fprintf(stderr, "                      scans, then among the nodes. Default: all records.\n");
	fprintf(stderr, "  -l, --node-list     <IP addr 1>:<port 1>[,<IP addr 2>:<port 2>[,...]]\n");
	fprintf(stderr, "                      <IP addr 1>:<TLS_NAME 1>:<port 1>[,<IP addr 2>:<TLS_NAME 2>:<port 2>[,...]]\n");
	fprintf(stderr, "                      Validate the given cluster nodes only. Default: validate the \n");
	fprintf(stderr, "                      whole cluster.\n");
	fprintf(stderr, "  -X, --partition-list <filter[,<filter>[...]]>\n");
	fprintf(stderr, "                      List of partitions to validate. Partition filters can be ranges, individual partitions, or \n");
	fprintf(stderr, "                      records after a specific digest within a single partition.\n");
	fprintf(stderr, "                      A single range is split into up to --parallel ranges, as the whole\n");
	fprintf(stderr, "                      namespace is. A digest, or each of several filters, is one scan.\n");
	fprintf(stderr, "                      Filter: <begin partition>[-<partition count>]|<digest>\n");
	fprintf(stderr, "                      begin partition: 0-4095\n");
	fprintf(stderr, "                      partition count: 1-4096 Default: 1\n");
	fprintf(stderr, "                      digest: base64 encoded string\n");
	fprintf(stderr, "                      Examples: 0-1000, 1000-1000, 2222, EjRWeJq83vEjRRI0VniavN7xI0U=\n");
	fprintf(stderr, "                      Default: 0-4096 (all partitions)\n");
	fprintf(stderr, "                      NOT allowed in configuration file\n");

	fprintf(stderr, "\n\n");
	fprintf(stderr, "Default configuration files are read from the following files in the given order:\n");
	fprintf(stderr, "/etc/aerospike/astools.conf ~/.aerospike/astools.conf\n");
	fprintf(stderr, "The following sections are read: (cluster asvalidation secret-agent include)\n");
	fprintf(stderr, "The following options effect configuration file behavior\n");
	fprintf(stderr, " --no-config-file \n");
	fprintf(stderr, "                      Do not read any config file. Default: disabled\n");
	fprintf(stderr, " --instance <name>\n");
	fprintf(stderr, "                      Read the sections of this instance. With instance `a`,\n");
	fprintf(stderr, "                      cluster_a is read in place of cluster, and asvalidation_a\n");
	fprintf(stderr, "                      and secret-agent_a in place of asvalidation and\n");
	fprintf(stderr, "                      secret-agent when the file has them.\n");
	fprintf(stderr, " --config-file <path>\n");
	fprintf(stderr, "                      Read this file after default configuration file.\n");
	fprintf(stderr, " --only-config-file <path>\n");
	fprintf(stderr, "                      Read only this configuration file.\n");
	fprintf(stderr, " --fail-on-skipped\n");
	fprintf(stderr, "                      Stop, before a password is read or asvalidation\n");
	fprintf(stderr, "                      connects, when a config file was skipped: a default\n");
	fprintf(stderr, "                      file, or one in an include directory, that couldn't be\n");
	fprintf(stderr, "                      read, one in an include directory that isn't a regular\n");
	fprintf(stderr, "                      file, or a directory in one that can't be opened. In a\n");
	fprintf(stderr, "                      config file: fail-on-skipped = true, in [asvalidation].\n");
	fprintf(stderr, "                      Default: false\n");
	fprintf(stderr, "A file that --config-file, --only-config-file or [include] file names must be\n");
	fprintf(stderr, "read, and a directory that [include] directory names must be opened, and\n");
	fprintf(stderr, "[include]s nest at most three deep. Any file that is read must load whole:\n");
	fprintf(stderr, "an error stops the run. A file in an include directory that can't be read or\n");
	fprintf(stderr, "isn't a regular file, or a directory in one that can't be opened, is skipped,\n");
	fprintf(stderr, "and then a secrets: password isn't fetched.\n");
	fprintf(stderr, "An include directory's files are read in the order of their paths, sorted\n");
	fprintf(stderr, "byte by byte, so where two set the same key, the one whose path sorts last\n");
	fprintf(stderr, "wins. Files an editor or a package manager leaves there are passed over: vim's\n");
	fprintf(stderr, "swap files (.NAME.swp), emacs' .#NAME and #NAME#, and names that end with '~',\n");
	fprintf(stderr, ".rpmsave, .rpmnew, .rpmorig, .dpkg-old, .dpkg-new or .dpkg-dist.\n");
}

// Whether the PEM key file is encrypted: "ENCRYPTED PRIVATE KEY", or an
// "ENCRYPTED" Proc-Type header. One that can't be read counts as encrypted, so
// an empty password is refused, as for a key that needs one.
static bool
key_encrypted(const char *path)
{
	FILE *fp = fopen(path, "r");

	if (fp == NULL) {
		return true;
	}

	char line[256];
	bool encrypted = false;

	while (! encrypted && fgets(line, sizeof(line), fp) != NULL) {
		encrypted = strstr(line, "ENCRYPTED") != NULL;
	}

	fclose(fp);
	return encrypted;
}

///
/// It all starts here.
///
int32_t
main(int32_t argc, char **argv)
{
	static struct option options[] = {
		// Non Config file options
		{ "verbose", no_argument, NULL, 'v' },
		{ "usage", no_argument, NULL, 'Z' },
		{ "version", no_argument, NULL, 'V' },

		{ "instance", required_argument, 0, CONFIG_FILE_OPT_INSTANCE},
		{ "config-file", required_argument, 0, CONFIG_FILE_OPT_FILE},
		{ "no-config-file", no_argument, 0, CONFIG_FILE_OPT_NO_CONFIG_FILE},
		{ "only-config-file", required_argument, 0, CONFIG_FILE_OPT_ONLY_CONFIG_FILE},

		{ "cdt-fix-ordered-list-unique", no_argument, NULL, CDT_FIX_OPT },
		{ "no-cdt-check-map-keys", no_argument, NULL, CDT_MAP_KEYS },
		{ "cdt-check-depth-only", no_argument, NULL, CDT_DEPTH_ONLY },
		{ "fail-on-cdt-depth", no_argument, NULL, CDT_FAIL_ON_DEPTH },
		{ "vector-fix", no_argument, NULL, VECTOR_FIX_OPT },
		{ "vector-check-only", no_argument, NULL, VECTOR_ONLY_OPT },
		{ "fail-on-vector", no_argument, NULL, VECTOR_FAIL_OPT },
		{ "fail-on-invalid-keys", no_argument, NULL, INVALID_KEYS_FAIL_OPT },
		{ "language-blob-fix", no_argument, NULL, LANG_FIX_OPT },

		// Config options
		{ "host", required_argument, 0, 'h'},
		{ "port", required_argument, 0, 'p'},
		{ "user", required_argument, 0, 'U'},
		{ "password", optional_argument, 0, 'P'},
		{ "auth", required_argument, 0, 'A' },

		{ "tlsEnable", no_argument, NULL, TLS_OPT_ENABLE },
		{ "tlsEncryptOnly", no_argument, NULL, TLS_OPT_ENCRYPT_ONLY },
		{ "tlsCaFile", required_argument, NULL, TLS_OPT_CA_FILE },
		{ "tlsCaPath", required_argument, NULL, TLS_OPT_CA_PATH },
		{ "tlsProtocols", required_argument, NULL, TLS_OPT_PROTOCOLS },
		{ "tlsCipherSuite", required_argument, NULL, TLS_OPT_CIPHER_SUITE },
		{ "tlsCrlCheck", no_argument, NULL, TLS_OPT_CRL_CHECK },
		{ "tlsCrlCheckAll", no_argument, NULL, TLS_OPT_CRL_CHECK_ALL },
		{ "tlsCertBlackList", required_argument, NULL, TLS_OPT_CERT_BLACK_LIST },
		{ "tlsLogSessionInfo", no_argument, NULL, TLS_OPT_LOG_SESSION_INFO },
		{ "tlsKeyFile", required_argument, NULL, TLS_OPT_KEY_FILE },
		{ "tlsCertFile", required_argument, NULL, TLS_OPT_CERT_FILE },

		{ "tls-enable", no_argument, NULL, TLS_OPT_ENABLE },
		{ "tls-cafile", required_argument, NULL, TLS_OPT_CA_FILE },
		{ "tls-capath", required_argument, NULL, TLS_OPT_CA_PATH },
		{ "tls-protocols", required_argument, NULL, TLS_OPT_PROTOCOLS },
		{ "tls-cipher-suite", required_argument, NULL, TLS_OPT_CIPHER_SUITE },
		{ "tls-crl-check", no_argument, NULL, TLS_OPT_CRL_CHECK },
		{ "tls-crl-check-all", no_argument, NULL, TLS_OPT_CRL_CHECK_ALL },
		{ "tls-cert-blackList", required_argument, NULL, TLS_OPT_CERT_BLACK_LIST },
		{ "tls-keyfile", required_argument, NULL, TLS_OPT_KEY_FILE },
		{ "tls-keyfile-password", optional_argument, NULL, TLS_OPT_KEY_FILE_PASSWORD },
		{ "tls-certfile", required_argument, NULL, TLS_OPT_CERT_FILE },
		{ "tls-name", required_argument, NULL, TLS_OPT_NAME },
		// The spellings the documentation uses, beside the ones above.
		{ "tls-log-session-info", no_argument, NULL, TLS_OPT_LOG_SESSION_INFO },
		{ "tls-crl-checkall", no_argument, NULL, TLS_OPT_CRL_CHECK_ALL },
		{ "tls-cert-blacklist", required_argument, NULL, TLS_OPT_CERT_BLACK_LIST },

		// secret-agent section in config file
		{ "sa-address", required_argument, NULL, SA_OPT_ADDRESS },
		{ "sa-port", required_argument, NULL, SA_OPT_PORT },
		{ "sa-timeout", required_argument, NULL, SA_OPT_TIMEOUT },
		{ "sa-ca-file", required_argument, NULL, SA_OPT_CA_FILE },
		{ "sa-cafile", required_argument, NULL, SA_OPT_CAFILE },

		// asvalidation section in config file
		{ "parallel", required_argument, NULL, 'w' },
		{ "bin-list", required_argument, NULL, 'B' },
		{ "services-alternate", no_argument, NULL, 'S' },
		{ "namespace", required_argument, NULL, 'n' },
		{ "set", required_argument, NULL, 's' },
		{ "output-file", required_argument, NULL, 'o' },
		{ "include-bin-data", no_argument, NULL, INCLUDE_BIN_DATA_OPT },
		{ "prefer-racks", required_argument, NULL, PREFER_RACKS_OPT },
		{ "max-records", required_argument, NULL, MAX_RECORDS_OPT },
		{ "recheck", required_argument, NULL, RECHECK_OPT },
		{ "fail-on-skipped", no_argument, NULL, FAIL_ON_SKIPPED_OPT },
		{ "remove-files", no_argument, NULL, 'r' },
		{ "partition-list", required_argument, NULL, 'X' },
		{ "node-list", required_argument, NULL, 'l' },
		{ "records-per-second", required_argument, NULL, 'L' },

		// Removed in 3.0. Their handlers exit with an error that names the
		// replacement, or for --compact, the reason. The arguments are
		// optional, so that the error shows without one too.
		{ "machine", optional_argument, NULL, 'm' },
		{ "directory", optional_argument, NULL, 'd' },
		{ "file-limit", optional_argument, NULL, 'F' },
		{ "nice", optional_argument, NULL, 'N' },
		{ "compact", no_argument, NULL, 'C' },
		{ NULL, 0, NULL, 0 }
	};


	int32_t res = EXIT_FAILURE;
	char *node_host = NULL;
	const char *sa_address = NULL;
	const char *sa_port = NULL;
	// --sa-ca-file, and asbackup's spelling, --sa-cafile, which it beats.
	const char *sa_ca_file = NULL;
	const char *sa_cafile = NULL;

	log_init();
	enable_client_log();

	backup_config conf;
	memset(&conf, 0, sizeof(backup_config));
	config_default(&conf);


	as_policy_scan policy;
	as_policy_scan_init(&policy);
	policy.base.socket_timeout = 10 * 60 * 1000;
	conf.policy = &policy;

	as_scan scan;
	as_scan_init(&scan, "", "");
	scan.deserialize_list_map = false;
	conf.scan = &scan;

	int32_t opt;
	uint64_t tmp;
	const char *optstring = "-h:Sp:A:U:P::n:s:d::o:F::rvCB:w:l:m::N::VZL:X:";

	// option string should start with '-' to avoid argv permutation
	// we need same argv sequence in third check to support space separated optional argument value
	while ((opt = getopt_long(argc, argv, optstring, options, 0)) != -1) {
		switch (opt) {
			case 'V':
				print_version();
				res = EXIT_SUCCESS;
				goto cleanup1;

			case 'Z':
				usage(argv[0]);
				res = EXIT_SUCCESS;
				goto cleanup1;
		}
	}

	char *config_fname = NULL;
	bool read_conf_files = true;
	bool read_only_conf_file = false;
	// Which of the options that choose what a scan reads, which --recheck
	// refuses, were on the command line rather than from a config file.
	bool cli_set = false;
	bool cli_node_list = false;
	bool cli_max_records = false;
	bool cli_prefer_racks = false;
	bool cli_bin_list = false;
	char *instance = NULL;

	// Reset to optind (internal variable)
	// to parse all options again
	optind = 0;
	while ((opt = getopt_long(argc, argv, optstring, options, 0)) != -1) {
		switch (opt) {
			case CONFIG_FILE_OPT_FILE:
				config_fname = optarg;
				break;

			case CONFIG_FILE_OPT_INSTANCE:
				instance = optarg;
				break;

			case CONFIG_FILE_OPT_NO_CONFIG_FILE:
				read_conf_files = false;
				break;

			case CONFIG_FILE_OPT_ONLY_CONFIG_FILE:
				config_fname = optarg;
				read_only_conf_file = true;
				break;
		}
	}

	if (read_conf_files) {
		if (read_only_conf_file) {
			if (! config_from_file(&conf, instance, config_fname, 0)) {
				goto cleanup1;
			}
		}
		else {
			if (! config_from_files(&conf, instance, config_fname)) {
				goto cleanup1;
			}
		}
	}
	else {
		if (read_only_conf_file) {
			fprintf(stderr, "--no-config-file and only-config-file are mutually exclusive option. Please enable only one.\n");
			goto cleanup1;
		}
	}

	// Reset to optind (internal variable)
	// to parse all options again
	optind = 0;
	while ((opt = getopt_long(argc, argv, optstring + 1, options, 0)) != -1) {
		switch (opt) {
		case 'h':
			conf.host = optarg;
			break;

		case 'p':
			if (! better_atoi(optarg, &tmp) || tmp < 1 || tmp > 65535) {
				err("Invalid port value %s", optarg);
				goto cleanup1;
			}

			conf.port = (int32_t)tmp;
			break;

		case 'U':
			conf.user = optarg;
			break;

		case 'P':
			if (optarg) {
				conf.password = optarg;
			}
			else {
				if (optind < argc && NULL != argv[optind] &&
						'-' != argv[optind][0] ) {
					// space separated argument value
					conf.password = argv[optind++];
				}
				else {
					// No password specified should
					// force it to default password
					// to trigger prompt.
					conf.password = DEFAULTPASSWORD;
				}
			}
			break;

		case 'A':
			conf.auth_mode = optarg;
			break;

		case 'n':
			as_strncpy(scan.ns, optarg, AS_NAMESPACE_MAX_SIZE);
			break;

		case 's':
			cf_free(conf.set_list);
			conf.set_list = safe_strdup(optarg);
			cli_set = true;
			break;

		case 'd':
		case 'F':
			err("%s was removed in asvalidation 3.0. Write the output to one "
					"file with -o, or to stdout with -o -.",
					opt == 'd' ? "--directory (-d)" : "--file-limit (-F)");
			goto cleanup1;

		case 'o':
			conf.output_file = optarg;
			break;

		case 'r':
			conf.remove_files = true;
			break;

		case 'L':
			if (! better_atoi(optarg, &tmp) || tmp > UINT32_MAX) {
				err("Invalid records-per-second value %s", optarg);
				goto cleanup1;
			}

			policy.records_per_second = (uint32_t)tmp;
			break;

		case 'v':
			as_log_set_level(AS_LOG_LEVEL_TRACE);
			verbose = true;
			break;

		case 'C':
			err("--compact (-C) was removed in asvalidation 3.0. The report holds "
					"bin values only with --include-bin-data, which base64-encodes "
					"them.");
			goto cleanup1;

		case 'B':
			cf_free(conf.bin_list);
			conf.bin_list = safe_strdup(optarg);
			cli_bin_list = true;
			break;

		case 'X':
			conf.partition_str = safe_strdup(optarg);
			break;

		case 'w':
			if (! better_atoi(optarg, &tmp) || tmp < 1 || tmp > MAX_PARALLEL) {
				err("Invalid parallelism value %s", optarg);
				goto cleanup1;
			}

			conf.parallel = (int32_t)tmp;
			break;

		case 'l':
			cf_free(conf.node_list);
			conf.node_list = safe_strdup(optarg);
			cli_node_list = true;
			break;

		case 'm':
			err("--machine (-m) was removed in asvalidation 3.0. Redirect "
					"standard error to read the JSON status and summary lines.");
			goto cleanup1;

		case 'N':
			err("--nice (-N) was removed in asvalidation 3.0. Limit the scan "
					"with --records-per-second (-L).");
			goto cleanup1;

		case 'S':
			conf.use_services_alternate = true;
			break;

		case TLS_OPT_ENABLE:
			conf.tls.enable = true;
			break;

		case TLS_OPT_CA_FILE:
			conf.tls.cafile = safe_strdup(optarg);
			break;

		case TLS_OPT_CA_PATH:
			conf.tls.capath = safe_strdup(optarg);
			break;

		case TLS_OPT_PROTOCOLS:
			conf.tls.protocols = safe_strdup(optarg);
			break;

		case TLS_OPT_CIPHER_SUITE:
			conf.tls.cipher_suite = safe_strdup(optarg);
			break;

		case TLS_OPT_CRL_CHECK:
			conf.tls.crl_check = true;
			break;

		case TLS_OPT_CRL_CHECK_ALL:
			conf.tls.crl_check_all = true;
			break;

		case TLS_OPT_CERT_BLACK_LIST:
			conf.tls.cert_blacklist = safe_strdup(optarg);
			break;

		case TLS_OPT_NAME:
			conf.tls_name = safe_strdup(optarg);
			break;

		case PREFER_RACKS_OPT:
			cf_free(conf.prefer_racks);
			conf.prefer_racks = safe_strdup(optarg);
			cli_prefer_racks = true;
			break;

		case TLS_OPT_LOG_SESSION_INFO:
			conf.tls.log_session_info = true;
			break;

		case TLS_OPT_KEY_FILE:
			conf.tls.keyfile = safe_strdup(optarg);
			break;

		case TLS_OPT_KEY_FILE_PASSWORD:
			if (optarg) {
				conf.tls.keyfile_pw = safe_strdup(optarg);
			} else {
				if (optind < argc && NULL != argv[optind] &&
						'-' != argv[optind][0] ) {
					// space separated argument value
					conf.tls.keyfile_pw = safe_strdup(argv[optind++]);
				} else {
					// No password specified should
					// force it to default password
					// to trigger prompt.
					conf.tls.keyfile_pw = safe_strdup(DEFAULTPASSWORD);
				}
			}
			break;

		case TLS_OPT_CERT_FILE:
			conf.tls.certfile = safe_strdup(optarg);
			break;

		case CONFIG_FILE_OPT_FILE:
		case CONFIG_FILE_OPT_INSTANCE:
		case CONFIG_FILE_OPT_NO_CONFIG_FILE:
		case CONFIG_FILE_OPT_ONLY_CONFIG_FILE:
			break;

		case SA_OPT_ADDRESS:
			sa_address = optarg;
			break;

		case SA_OPT_PORT:
			sa_port = optarg;
			break;

		case SA_OPT_TIMEOUT:
			if (! sa_config_set_timeout(&conf.sa, optarg)) {
				err("Invalid --sa-timeout value %s; it must be %s", optarg,
						sa_config_expected("sa-timeout"));
				goto cleanup1;
			}
			break;

		case SA_OPT_CAFILE:
			err("Warning: --sa-cafile is deprecated. Use --sa-ca-file.");
			sa_cafile = optarg;
			break;

		case SA_OPT_CA_FILE:
			sa_ca_file = optarg;
			break;

		case CDT_FIX_OPT:
			conf.cdt_fix = true;
			break;

		case CDT_MAP_KEYS:
			conf.check_map_keys = false;
			break;

		case CDT_DEPTH_ONLY:
			conf.cdt_depth_only = true;
			break;

		case CDT_FAIL_ON_DEPTH:
			conf.fail_on_cdt_depth = true;
			break;

		case VECTOR_FIX_OPT:
			conf.vector_fix = true;
			break;

		case LANG_FIX_OPT:
			conf.lang_fix = true;
			break;

		case VECTOR_ONLY_OPT:
			conf.vector_only = true;
			break;

		case VECTOR_FAIL_OPT:
			conf.fail_on_vector = true;
			break;

		case INVALID_KEYS_FAIL_OPT:
			conf.fail_on_invalid_keys = true;
			break;

		case INCLUDE_BIN_DATA_OPT:
			conf.include_bin_data = true;
			break;

		case MAX_RECORDS_OPT:
			if (! better_atoi(optarg, &tmp) || tmp < 1) {
				err("Invalid max-records value %s; it must be at least 1", optarg);
				goto cleanup1;
			}

			conf.max_records = tmp;
			cli_max_records = true;
			break;

		case RECHECK_OPT:
			cf_free(conf.recheck_file);
			conf.recheck_file = safe_strdup(optarg);
			break;

		case FAIL_ON_SKIPPED_OPT:
			conf.fail_on_skipped = true;
			break;

		default:
			usage(argv[0]);
			goto cleanup1;
		}
	}

	if (optind < argc) {
		err("Unexpected trailing argument %s", argv[optind]);
		goto cleanup1;
	}

	// Before a password is read or asked for, a Secret Agent is asked, or the
	// cluster is reached. A skipped file may have held the TLS settings. The
	// error names the first one skipped; a "Skipped config file" or "cannot
	// read config file" line names each.
	if (conf.fail_on_skipped && conf.sa.skipped_file != NULL) {
		err("Config file %s was skipped, and fail-on-skipped is set",
				conf.sa.skipped_file);
		goto cleanup1;
	}

	// --recheck reads the records a report names, so the options that choose
	// what a scan reads don't apply, and are refused on the command line. A
	// config file other runs share can set them too: its set, max-records and
	// prefer-racks are passed over, but its node-list and bin_list are
	// refused, since without them the run would connect elsewhere or check
	// bins the report's run skipped.
	if (conf.recheck_file != NULL) {
		const char *other = cli_set ? "--set" :
				conf.partition_str != NULL ? "--partition-list" :
				cli_node_list ? "--node-list" :
				cli_max_records ? "--max-records" :
				cli_prefer_racks ? "--prefer-racks" :
				cli_bin_list ? "--bin-list" :
				conf.node_list != NULL ? "node-list from a config file" :
				conf.bin_list != NULL ? "bin_list from a config file" : NULL;

		if (other != NULL) {
			err("--recheck reads the records a report names, so it can't be "
					"used with %s", other);
			goto cleanup1;
		}

		cf_free(conf.set_list);
		conf.set_list = NULL;
		cf_free(conf.prefer_racks);
		conf.prefer_racks = NULL;
		conf.max_records = 0;
	}

	const char *ca_opt = sa_ca_file != NULL ? "sa-ca-file" : "sa-cafile";
	const char *ca_file = sa_ca_file != NULL ? sa_ca_file : sa_cafile;

	if (ca_file != NULL && ! sa_config_set_ca_file(&conf.sa, ca_file)) {
		err("Invalid --%s value; it must be %s", ca_opt,
				sa_config_expected("sa-ca-file"));
		goto cleanup1;
	}

	const char *bad_sa = sa_config_set_address(&conf.sa, sa_address, sa_port);

	if (bad_sa != NULL) {
		err("Invalid --%s value %s; it must be %s", bad_sa,
				strcmp(bad_sa, "sa-port") == 0 ? sa_port : sa_address,
				sa_config_expected(bad_sa));
		goto cleanup1;
	}

	if ((conf.port >= 0 || conf.host != NULL) && conf.node_list != NULL) {
		err("Invalid options: --host and --port are mutually exclusive with --node-list.");
		goto cleanup1;
	}

	if (conf.port < 0) {
		conf.port = DEFAULT_PORT;
	}

	if (conf.host == NULL) {
		conf.host = DEFAULT_HOST;
	}

	if (scan.ns[0] == 0) {
		err("Please specify a namespace (-n option)");
		goto cleanup1;
	}

	if (conf.set_list != NULL && ! parse_set_list(conf.set_list, &conf.sets_v)) {
		goto cleanup1;
	}

	// One set is a set scan. More are a namespace scan, with a filter that
	// passes only their records.
	if (conf.sets_v.size == 1) {
		as_strncpy(scan.set, as_vector_get(&conf.sets_v, 0), AS_SET_MAX_SIZE);
	}
	else if (conf.sets_v.size > 1) {
		conf.set_filter = set_filter_exp(&conf.sets_v);
		policy.base.filter_exp = conf.set_filter;
	}

	if (conf.output_file == NULL) {
		err("Please specify an output file (-o), or - for stdout.");
		goto cleanup1;
	}

	struct stat out_st;

	if (strcmp(conf.output_file, "-") != 0 &&
			stat(conf.output_file, &out_st) == 0 && S_ISDIR(out_st.st_mode)) {
		err("%s is a directory. -o takes a file path, such as %s/report.ndjson.",
				conf.output_file, conf.output_file);
		goto cleanup1;
	}

	if (strcmp(conf.output_file, "-") != 0 && ! output_path_ok(conf.output_file)) {
		goto cleanup1;
	}

	if (conf.cdt_depth_only && conf.cdt_fix) {
		err("Invalid options: --cdt-check-depth-only is mutually exclusive with "
				"--cdt-fix-ordered-list-unique.");
		goto cleanup1;
	}

	if (conf.vector_only && (conf.cdt_depth_only || conf.cdt_fix)) {
		err("Invalid options: --vector-check-only is mutually exclusive with "
				"--cdt-check-depth-only and --cdt-fix-ordered-list-unique.");
		goto cleanup1;
	}

	// Map keys aren't type-checked in this mode, so the summary leaves out the
	// key counts.
	if (conf.vector_only) {
		conf.check_map_keys = false;
	}

	if (conf.lang_fix && (conf.cdt_depth_only || conf.vector_only)) {
		err("Invalid options: --language-blob-fix needs the language blob check, "
				"which --cdt-check-depth-only and --vector-check-only skip.");
		goto cleanup1;
	}

	if (conf.fail_on_invalid_keys && ! conf.check_map_keys) {
		err("Invalid options: --fail-on-invalid-keys needs the map key check, "
				"which --no-cdt-check-map-keys and --vector-check-only skip.");
		goto cleanup1;
	}

	if (conf.node_list != NULL && conf.partition_str != NULL) {
		err("node-list is mutually exclusive with partition-list");
		goto cleanup1;
	}

	// Racks apply to partition scans only, and -l scans the nodes it names.
	if (conf.node_list != NULL && conf.prefer_racks != NULL) {
		err("prefer-racks is mutually exclusive with node-list");
		goto cleanup1;
	}

	if (conf.prefer_racks != NULL && ! parse_rack_ids(conf.prefer_racks, NULL)) {
		goto cleanup1;
	}

	if (conf.recheck_file != NULL) {
		bool from_stdin = strcmp(conf.recheck_file, "-") == 0;
		FILE *in = from_stdin ? stdin : fopen(conf.recheck_file, "r");

		if (in == NULL) {
			err_code("Error while opening %s", conf.recheck_file);
			goto cleanup1;
		}

		bool loaded = recheck_load(in, from_stdin ? "standard input" :
				conf.recheck_file, scan.ns, &conf.recheck_v);

		if (! from_stdin) {
			fclose(in);
		}

		if (! loaded) {
			goto cleanup1;
		}

	}

	// --parallel counts the nodes scanned at once with -l, and the partition
	// ranges otherwise, each of which reads from every node at once.
	if (conf.parallel == 0) {
		conf.parallel = conf.node_list != NULL ? DEFAULT_PARALLEL :
				DEFAULT_PARALLEL_RANGES;
	}

	node_spec *node_specs = NULL;
	uint32_t n_node_specs = 0;

	if (conf.node_list != NULL) {
		if (verbose) {
			ver("Parsing node list %s", conf.node_list);
		}

		if (! parse_node_list(conf.node_list, &node_specs, &n_node_specs)) {
			err("Error while parsing node list");
			goto cleanup2;
		}

		node_host = node_spec_host(&node_specs[0]);
		conf.host = node_host;
		conf.port = ntohs(node_specs[0].port);

		for (uint32_t i = 0; i < n_node_specs; i++) {
			cf_free(node_specs[i].tls_name_str);
			node_specs[i].tls_name_str = NULL;
		}
	}
	else if (conf.partition_str != NULL) {
		if (verbose) {
			ver("Parsing partition-list '%s'", conf.partition_str);
		}

		if (! parse_partition_list(conf.partition_str, &conf.filters_v)) {
			err("Error while parsing partition-list '%.*s%s'",
					err_name_len(conf.partition_str), conf.partition_str,
					err_name_more(conf.partition_str));
			goto cleanup1;
		}
	}

	signal(SIGINT, sig_hand);
	signal(SIGTERM, sig_hand);

	// The banner, the one plain line before the status lines.
	char banner[1024];
	char sets_str[512];

	if (conf.recheck_file != NULL) {
		snprintf(sets_str, sizeof(sets_str), "[from %s]",
				strcmp(conf.recheck_file, "-") == 0 ? "stdin" : conf.recheck_file);
	}
	else {
		format_set_list(&conf.sets_v, sets_str, sizeof(sets_str));
	}
	snprintf(banner, sizeof(banner),
			"validation of %s (namespace: %s, set: %s, bins: %s) to %s",
			conf.host, scan.ns, sets_str,
			conf.bin_list == NULL ? "[all]" : conf.bin_list,
			strcmp(conf.output_file, "-") == 0 ? "[stdout]" : conf.output_file);
	log_raw(banner);

	// After the banner, which a script reads first. A report from a run with
	// no findings is empty, but so is the input of a pipeline that failed
	// before it wrote anything.
	if (conf.recheck_file != NULL && conf.recheck_v.size == 0) {
		err("Warning: %s names no records, so none are read",
				strcmp(conf.recheck_file, "-") == 0 ? "standard input" :
				conf.recheck_file);
	}

	if (conf.bin_list != NULL && !init_scan_bins(conf.bin_list, &scan)) {
		err("Error while setting scan bin list");
		goto cleanup2;
	}

	as_config as_conf;
	as_config_init(&as_conf);
	as_conf.conn_timeout_ms = TIMEOUT;
	// Servers that support it say why they refuse a fix's write.
	as_conf.policies.operate.base.error_detail_verbosity =
			AS_ERROR_DETAIL_MESSAGE;
	as_conf.use_services_alternate = conf.use_services_alternate;
	// A partition scan runs its node commands on the client's thread pool, a
	// thread per node, so the pool caps the scans that run at once on all
	// nodes together. The client starts every thread at connect, so the pool
	// gets 32 threads per --parallel scan, up to THREAD_POOL_MAX (256). At most
	// the pool divided by the nodes then run at once, which the scan plan below
	// sets, with a warning: every --parallel scan up to 8 on up to 32 nodes.
	// --recheck's batch reads use the pool too. -l scans each node from its own
	// thread, without the pool, so it's left as it is.
	if (conf.node_list == NULL &&
			(uint32_t)conf.parallel * 32 > as_conf.thread_pool_size) {
		as_conf.thread_pool_size = (uint32_t)conf.parallel * 32;

		if (as_conf.thread_pool_size > THREAD_POOL_MAX) {
			as_conf.thread_pool_size = THREAD_POOL_MAX;
		}
	}

	uint32_t thread_pool_size = as_conf.thread_pool_size;

	if (! as_config_add_hosts(&as_conf, conf.host, (uint16_t)conf.port)) {
		err("Invalid conf.host(s) string %s", conf.host);
		goto cleanup3;
	}

	set_client_options(&as_conf, &policy, conf.tls_name, conf.prefer_racks);

	if (conf.auth_mode && ! as_auth_mode_from_string(&as_conf.auth_mode,
			conf.auth_mode)) {
		err("Invalid authentication mode %s. Allowed values are INTERNAL / EXTERNAL / EXTERNAL_INSECURE / PKI",
				conf.auth_mode);
		goto cleanup2;
	}

	if (conf.user) {
		bool ask = strcmp(conf.password, DEFAULTPASSWORD) == 0;
		char *password = ask ? password_ask("Enter Password: ", "password") :
				password_find(conf.password, "password", AS_PASSWORD_SIZE - 1,
						false, &conf.sa);

		if (password == NULL) {
			goto cleanup2;
		}

		// With no terminal, getpass() can read standard input, and return
		// nothing at its end.
		if (ask && password[0] == '\0') {
			err("No password was typed, or there is no terminal to type it on");
			password_free(password);
			goto cleanup2;
		}

		bool set = as_config_set_user(&as_conf, conf.user, password);

		password_free(password);

		if (! set) {
			err("Invalid password for user name `%s`", conf.user);
			goto cleanup2;
		}
	}

	if (conf.tls.keyfile && conf.tls.keyfile_pw) {
		bool ask = strcmp(conf.tls.keyfile_pw, DEFAULTPASSWORD) == 0;
		char *password = ask ?
				password_ask("Enter TLS-Keyfile Password: ", "TLS key password") :
				password_find(conf.tls.keyfile_pw, "TLS key password",
						TLS_KEY_PASSWORD_MAX, true, &conf.sa);

		if (password == NULL) {
			// The user's password is in as_conf by now.
			password_wipe(as_conf.password, sizeof(as_conf.password));
			goto cleanup2;
		}

		// An empty answer is no terminal, or standard input already read to
		// its end, as with --recheck -. A key that isn't encrypted needs no
		// password, as in 2.4: the key is loaded without one.
		if (ask && password[0] == '\0') {
			password_free(password);
			password = NULL;

			if (key_encrypted(conf.tls.keyfile)) {
				err("No TLS key password was typed, or there is no terminal to "
						"type it on");
				password_wipe(as_conf.password, sizeof(as_conf.password));
				goto cleanup2;
			}
		}

		// The value it replaces can be the password itself.
		password_free(conf.tls.keyfile_pw);
		conf.tls.keyfile_pw = password;
	}

	memcpy(&as_conf.tls, &conf.tls, sizeof(as_config_tls));
	memset(&conf.tls, 0, sizeof(conf.tls));

	if (verbose) {
		ver("TLS: %s, session info %s, CRL check %s", as_conf.tls.enable ?
				"enabled" : "disabled", as_conf.tls.log_session_info ?
				"logged" : "not logged", as_conf.tls.crl_check_all ? "all" :
				as_conf.tls.crl_check ? "leaf" : "off");
	}

	aerospike as;
	aerospike_init(&as, &as_conf);
	// The client copied it.
	password_wipe(as_conf.password, sizeof(as_conf.password));
	conf.as = &as;
	as_error ae;

	if (verbose) {
		ver("Connecting to cluster");
	}

	if (aerospike_connect(&as, &ae) != AEROSPIKE_OK) {
		err("Error while connecting to %s:%d - code %d: %s at %s:%d", conf.host, conf.port, ae.code,
				ae.message, ae.file, ae.line);

		// A pool the host can't start fails the connect. Below the cap, a
		// lower --parallel asks for fewer threads; -l doesn't size the pool.
		if (strstr(ae.message, "thread pool") != NULL && conf.node_list == NULL &&
				thread_pool_size / 32 > 1) {
			err("The client's thread pool has %u threads, 32 for each --parallel "
					"scan; a --parallel below %u asks for fewer",
					thread_pool_size, thread_pool_size / 32);
		}

		goto cleanup4;
	}

	char (*node_names)[][AS_NODE_NAME_SIZE] = NULL;
	uint32_t n_node_names;

	get_node_names(as.cluster, node_specs, n_node_specs, &node_names,
			&n_node_names);

	if (n_node_specs > 0 && n_node_specs != n_node_names) {
		err("Invalid node list. Duplicate nodes? Nodes from different clusters?");
		goto cleanup5;
	}

	if (verbose) {
		ver("Processing %u node(s)", n_node_names);
	}

	if (n_node_names == 0) {
		err("No nodes left in the cluster");
		goto cleanup5;
	}

	if (conf.sets_v.size > 1 &&
			! check_set_list_servers(&as, node_names, n_node_names)) {
		goto cleanup5;
	}

	atomic_store(&conf.rec_count_reported, 0);
	atomic_store(&conf.report_bytes, 0);
	atomic_store(&conf.rec_count_checked, 0);
	uint64_t rec_count_estimate;

	if (conf.recheck_file != NULL) {
		rec_count_estimate = conf.recheck_v.size;
	}
	else if (!get_object_count(&as, scan.ns, &conf.sets_v, node_names, n_node_names,
			&rec_count_estimate)) {
		err("Error while counting cluster objects");
		goto cleanup5;
	}

	// -X scans part of the namespace: expect that share of its records.
	if (conf.node_list == NULL && conf.filters_v.size > 0) {
		uint64_t n_partitions = 0;

		for (uint32_t i = 0; i < conf.filters_v.size; i++) {
			n_partitions += ((as_partition_filter *)
					as_vector_get(&conf.filters_v, i))->count;
		}

		rec_count_estimate = rec_count_estimate * n_partitions / N_PARTITIONS;
	}

	conf.rec_count_estimate = conf.max_records != 0 &&
			rec_count_estimate > conf.max_records ?
			conf.max_records : rec_count_estimate;

	if (verbose) {
		ver("Expecting %" PRIu64 " record(s)", conf.rec_count_estimate);
	}

	if (! clean_output_file(conf.output_file, conf.remove_files)) {
		goto cleanup5;
	}

	FILE *shared_fd = NULL;
	void *fd_buf = NULL;

	// The validation threads share the report. Open it before the counter
	// thread starts, so a report that can't be created stops the run without
	// a progress bar or a summary of a scan that never ran.
	if (! open_file(conf.output_file, &shared_fd, &fd_buf)) {
		err("Error while opening shared output file");
		goto cleanup5;
	}

	pthread_t counter_thread;
	counter_thread_args counter_args;
	cf_clock scan_start_ms = cf_getms();
	char exit_reason[160] = "";
	counter_args.conf = &conf;
	counter_args.node_names = node_names;
	counter_args.n_node_names = n_node_names;

	if (verbose) {
		ver("Creating counter thread");
	}

	if (pthread_create(&counter_thread, NULL, counter_thread_func,
			&counter_args) != 0) {
		err_code("Error while creating counter thread");
		close_file(&shared_fd, &fd_buf);
		goto cleanup5;
	}

	// The jobs: with -l, a node scan of each listed node; otherwise a partition
	// scan of each -X filter. The whole namespace, or a single -X range, is
	// split into --parallel ranges. A partition scan reads from every node at
	// once.
	bool by_node = conf.node_list != NULL;
	as_vector *filters = &conf.filters_v;
	uint32_t first = 0;
	uint32_t count = N_PARTITIONS;
	bool recheck = conf.recheck_file != NULL;
	bool split = ! by_node && ! recheck && filters->size == 0;

	if (! by_node && filters->size == 1) {
		as_partition_filter *f = as_vector_get(filters, 0);

		split = ! f->digest.init;
		first = f->begin;
		count = f->count;

		if (split) {
			as_vector_destroy(filters);
		}
	}

	if (split) {
		uint32_t n = (uint32_t)conf.parallel < count ? (uint32_t)conf.parallel :
				count;

		as_vector_init(filters, sizeof(as_partition_filter), n);

		for (uint32_t i = 0; i < n; i++) {
			as_partition_filter f;
			uint32_t part_begin;
			uint32_t part_count;

			scan_plan_range(first, count, n, i, &part_begin, &part_count);
			as_partition_filter_set_range(&f, part_begin, part_count);
			as_vector_append(filters, &f);
		}
	}

	uint32_t n_jobs = recheck ?
			(conf.recheck_v.size + RECHECK_JOB - 1) / RECHECK_JOB :
			by_node ? n_node_names : filters->size;
	uint32_t n_threads = (uint32_t)conf.parallel > n_jobs ? n_jobs :
			(uint32_t)conf.parallel;
	uint32_t job_rps = policy.records_per_second;

	if (recheck) {
		// Each batch job reads at its share of --records-per-second.
		job_rps = scan_plan_rps(policy.records_per_second, &n_threads);
	}
	else if (! by_node) {
		scan.concurrent = true;

		// Each scan takes a pool thread per node.
		uint32_t pool = as.config.thread_pool_size;
		uint32_t fit = n_node_names > 1 ? pool / n_node_names : n_threads;

		if (fit == 0) {
			fit = 1;
		}

		if (n_threads > fit) {
			err("Warning: the client's %u threads run %u scans at once on %u "
					"nodes, not --parallel %u", pool, fit, n_node_names, n_threads);
			n_threads = fit;
		}

		// A node serves up to n_threads scans at once.
		job_rps = scan_plan_rps(policy.records_per_second, &n_threads);
	}

	pthread_t backup_threads[MAX_PARALLEL];
	backup_thread_args backup_args;
	memset(&backup_args, 0, sizeof(backup_args));
	backup_args.conf = &conf;
	backup_args.shared_fd = shared_fd;
	cf_queue *job_queue = cf_queue_create(sizeof (backup_thread_args), true);

	if (job_queue == NULL) {
		err_code("Error while allocating job queue");
		close_file(&shared_fd, &fd_buf);
		goto cleanup6;
	}

	if (verbose) {
		ver("Pushing %u job(s) to job queue", n_jobs);
	}

	uint32_t n_queued = 0;
	// Partition jobs share --max-records by their partition counts, a digest
	// counting as one. Node jobs share it evenly.
	uint32_t *weights = NULL;

	if (! by_node && conf.max_records != 0) {
		weights = safe_malloc(n_jobs * sizeof(uint32_t));

		for (uint32_t i = 0; i < n_jobs; i++) {
			weights[i] = ((as_partition_filter *)as_vector_get(filters, i))->count;
		}
	}

	for (uint32_t i = 0; i < n_jobs; i++) {
		// Each job gets its share of --max-records. A cap below the number of
		// jobs leaves some with none, and those don't run.
		backup_args.max_records = conf.max_records == 0 ? 0 :
				scan_plan_quota(conf.max_records, weights, n_jobs, i);

		if (conf.max_records != 0 && backup_args.max_records == 0) {
			continue;
		}

		if (recheck) {
			uint32_t start = i * RECHECK_JOB;
			uint32_t count = conf.recheck_v.size - start < RECHECK_JOB ?
					conf.recheck_v.size - start : RECHECK_JOB;

			backup_args.recheck = true;
			backup_args.batch_start = start;
			backup_args.batch_count = count;
			backup_args.records_per_second = job_rps;
			snprintf(backup_args.label, sizeof(backup_args.label),
					"report records %u-%u", start + 1, start + count);
		}
		else if (by_node) {
			memcpy(backup_args.node_name, (*node_names)[i], AS_NODE_NAME_SIZE);
			snprintf(backup_args.label, sizeof(backup_args.label), "node %s",
					(*node_names)[i]);
			backup_args.records_per_second = policy.records_per_second;
		}
		else {
			as_partition_filter *f = as_vector_get(filters, i);

			memcpy(&backup_args.filter, f, sizeof(as_partition_filter));
			backup_args.use_partition_filter = true;
			backup_args.records_per_second = job_rps;

			if (f->digest.init) {
				snprintf(backup_args.label, sizeof(backup_args.label),
						"partition %u after a digest", f->begin);
			}
			else if (f->count == 1) {
				snprintf(backup_args.label, sizeof(backup_args.label),
						"partition %u", f->begin);
			}
			else {
				snprintf(backup_args.label, sizeof(backup_args.label),
						"partitions %u-%u", f->begin, f->begin + f->count - 1);
			}
		}

		if (cf_queue_push(job_queue, &backup_args) != CF_QUEUE_OK) {
			err("Error while queueing backup job");
			cf_free(weights);
			goto cleanup8;
		}

		n_queued++;
	}

	cf_free(weights);

	if (filters->size > 0) {
		as_vector_destroy(filters);
	}

	if (n_threads > n_queued) {
		n_threads = n_queued;
	}

	uint32_t n_threads_ok = 0;

	if (verbose) {
		ver("Creating %u validation thread(s)", n_threads);
	}

	for (uint32_t i = 0; i < n_threads; ++i) {
		if (pthread_create(&backup_threads[i], NULL, backup_thread_func,
				job_queue) != 0) {
			err_code("Error while creating validation thread");
			goto cleanup9;
		}

		++n_threads_ok;
	}

	res = EXIT_SUCCESS;

cleanup9:
	if (verbose) {
		ver("Waiting for %u validation thread(s)", n_threads_ok);
	}

	void *thread_res;

	for (uint32_t i = 0; i < n_threads_ok; i++) {
		if (safe_join(backup_threads[i], &thread_res) != 0) {
			err_code("Error while joining validation thread");
			stop = true;
			res = EXIT_FAILURE;
		}
		else if (thread_res != (void *)EXIT_SUCCESS) {
			if (verbose) {
				ver("Validation thread failed");
			}

			res = EXIT_FAILURE;
		}
	}

	if (res == EXIT_SUCCESS && conf.fail_on_cdt_depth &&
			atomic_load(&conf.cdt_depth_over) +
					atomic_load(&conf.cdt_depth_over_strict) != 0) {
		snprintf(exit_reason, sizeof(exit_reason), "Exiting with code %d: "
				"lists or maps are nested deeper than %u levels.", EXIT_CDT_DEPTH,
				conf.cdt_max_depth);
		res = EXIT_CDT_DEPTH;
	}

	// With --vector-fix, only the findings the fix left behind count.
	uint64_t n_vector_findings = vector_stats_malformed(&conf.vector) +
			atomic_load(&conf.vector.cdt_bins);

	if (conf.vector_fix) {
		n_vector_findings -= atomic_load(&conf.vector.fixed) +
				atomic_load(&conf.vector.cdt_fixed);
	}

	if (res == EXIT_SUCCESS && conf.fail_on_vector && n_vector_findings != 0) {
		snprintf(exit_reason, sizeof(exit_reason), "Exiting with code %d: "
				"malformed vectors or vector bytes in lists/maps are left.",
				EXIT_VECTOR);
		res = EXIT_VECTOR;
	}

	if (res == EXIT_SUCCESS && conf.fail_on_invalid_keys &&
			atomic_load(&conf.cdt_list.cf_invalidkey) +
					atomic_load(&conf.cdt_map.cf_invalidkey) != 0) {
		snprintf(exit_reason, sizeof(exit_reason), "Exiting with code %d: "
				"some map keys are ones that Aerospike Database 7.1 and later refuse.",
				EXIT_INVALID_KEYS);
		res = EXIT_INVALID_KEYS;
	}

cleanup8:
	if (! close_file(&shared_fd, &fd_buf)) {
		err("Error while closing shared output file");
		res = EXIT_FAILURE;
	}

	cf_queue_destroy(job_queue);

cleanup6:
	stop = true;

	if (verbose) {
		ver("Waiting for counter thread");
	}

	if (safe_join(counter_thread, NULL) != 0) {
		err_code("Error while joining counter thread");
		res = EXIT_FAILURE;
	}

	// A later failure overrides the --fail-on reason.
	if (res == EXIT_FAILURE) {
		exit_reason[0] = 0;
	}

	if (atomic_load(&conf.cdt_dup_unchecked) != 0) {
		err("Warning: %" PRIu64 " map bin(s) could not be fully checked for "
				"duplicate keys: too many or too long keys with a NaN inside, "
				"or out of memory", conf.cdt_dup_unchecked);
	}

	print_summary(&conf, n_node_names, res != EXIT_FAILURE,
			cf_getms() - scan_start_ms, exit_reason);

cleanup5:
	if (node_names != NULL) {
		cf_free(node_names);
	}

	aerospike_close(&as, &ae);

cleanup4:
	// The client frees its copies of the passwords without wiping them: the
	// TLS key password is the buffer password_find() returned, and the user's
	// password was copied in by aerospike_init(), and into config_orig with
	// AEROSPIKE_CLIENT_CONFIG_URL. The client reads them only to connect, and
	// from the tend thread, which has stopped by now; the TLS settings aren't
	// reloaded.
	password_wipe_client(&as);
	aerospike_destroy(&as);

cleanup3:
cleanup2:
	if (node_specs != NULL) {
		cf_free(node_specs);
	}

cleanup1:
	cf_free(node_host);
	sa_config_destroy(&conf.sa);

	if (conf.node_list != NULL) {
		cf_free(conf.node_list);
	}

	if (conf.tls_name != NULL) {
		cf_free(conf.tls_name);
	}

	if (conf.prefer_racks != NULL) {
		cf_free(conf.prefer_racks);
	}

	if (conf.bin_list != NULL) {
		cf_free(conf.bin_list);
	}

	cf_free(conf.set_list);
	as_vector_destroy(&conf.sets_v);
	cf_free(conf.recheck_file);
	recheck_destroy(&conf.recheck_v);

	if (conf.set_filter != NULL) {
		as_exp_destroy(conf.set_filter);
	}

	if (conf.tls.cafile != NULL) {
		cf_free(conf.tls.cafile);
	}

	if (conf.tls.capath != NULL) {
		cf_free(conf.tls.capath);
	}

	if (conf.tls.protocols != NULL) {
		cf_free(conf.tls.protocols);
	}

	if (conf.tls.cipher_suite != NULL) {
		cf_free(conf.tls.cipher_suite);
	}

	if (conf.tls.cert_blacklist != NULL) {
		cf_free(conf.tls.cert_blacklist);
	}

	if (conf.tls.keyfile != NULL) {
		cf_free(conf.tls.keyfile);
	}

	// Set only when the run stopped before the client took it.
	password_free(conf.tls.keyfile_pw);

	if (conf.tls.certfile != NULL) {
		cf_free(conf.tls.certfile);
	}

	as_scan_destroy(&scan);

	if (verbose) {
		ver("Exiting with status code %d", res);
	}

	return res;
}

static void
config_default(backup_config *conf)
{
	conf->host = NULL;
	conf->use_services_alternate = false;
	conf->port = -1;
	conf->user = NULL;
	conf->password = DEFAULTPASSWORD;
	conf->auth_mode = NULL;
	conf->remove_files = false;
	conf->bin_list = NULL;
	conf->node_list = NULL;
	conf->set_list = NULL;
	as_vector_init(&conf->sets_v, AS_SET_MAX_SIZE, 4);
	conf->recheck_file = NULL;
	as_vector_init(&conf->recheck_v, sizeof(recheck_rec), 64);
	conf->set_filter = NULL;
	conf->tls_name = NULL;
	conf->prefer_racks = NULL;
	conf->partition_str = NULL;
	memset(&conf->filters_v, 0, sizeof(as_vector));
	conf->output_file = NULL;
	conf->include_bin_data = false;
	conf->parallel = 0;
	conf->max_records = 0;

	conf->check_map_keys = true;
	conf->cdt_depth_only = false;
	conf->fail_on_cdt_depth = false;
	conf->cdt_max_depth = DEFAULT_CDT_MAX_DEPTH;

	conf->vector_fix = false;
	conf->vector_only = false;
	conf->lang_fix = false;
	conf->fail_on_vector = false;
	conf->fail_on_invalid_keys = false;

	memset(&conf->tls, 0, sizeof(as_config_tls));
	sa_config_init(&conf->sa);
}
