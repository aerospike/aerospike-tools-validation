// Copyright 2015 Aerospike
// SPDX-License-Identifier: Apache-2.0

#include <aerospike/as_exp.h>

#include <summary.h>
#include <utils.h>

#if defined __APPLE__
#define MUTEX_INIT PTHREAD_RECURSIVE_MUTEX_INITIALIZER      ///< Mutex initializer on OS X.
#else
#define MUTEX_INIT PTHREAD_RECURSIVE_MUTEX_INITIALIZER_NP   ///< Mutex initializer on Linux.
#endif

/// The client's name and version in the user agent it sends to each server.
/// Defined in the C client, but in none of its headers.
extern char *aerospike_client_language;
extern char *aerospike_client_version;

static pthread_mutex_t mutex = MUTEX_INIT;                  ///< Mutex used by safe_lock()
                                                            ///  and safe_unlock().
bool verbose = false;                                       ///< Enables verbose logging.
bool log_tty = false;                                       ///< Standard error is a terminal.

// Serializes every write to standard error, so that log lines, the progress
// bar and the status lines don't interleave.
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

// The progress bar on the terminal's last line, or "" when none is shown. A
// log line clears it, and redraws it below.
static char log_bar_line[PROGRESS_LINE_SZ];

static void
bar_clear(void)
{
	if (log_bar_line[0] != 0) {
		fputs("\r\033[K", stderr);
	}
}

static void
bar_draw(void)
{
	if (log_bar_line[0] != 0) {
		fputs(log_bar_line, stderr);
		fflush(stderr);
	}
}

///
/// Determine the current thread's ID.
///
static pid_t
thread_id(void)
{
#if !defined __APPLE__
	return (pid_t)syscall(SYS_gettid);
#elif MAC_OS_X_VERSION_MAX_ALLOWED < MAC_OS_X_VERSION_10_12
	return (pid_t)syscall(SYS_thread_selfid);
#else
	uint64_t tid;
	pthread_threadid_np(NULL, &tid);
	return (pid_t)tid;
#endif
}

///
/// Central log function. Writes a single log message.
///
/// @param tag     The severity tag.
/// @param prefix  A prefix to be prepended to the log message.
/// @param format  The format string for the log message.
/// @param args    The arguments for the log message, according to the format string.
/// @param error   Indicates that errno information is to be added to the log message.
///
static void
log_line(const char *tag, const char *prefix, const char *format, va_list args, bool error)
{
	char buffer[10000];
	time_t now;
	struct tm now_tm;

	if ((now = time(NULL)) == (time_t)-1) {
		fprintf(stderr, "Error while getting current time, error %d, %s\n", errno, strerror(errno));
		exit(EXIT_FAILURE);
	}

	if (gmtime_r(&now, &now_tm) == NULL) {
		fprintf(stderr, "Error while calculating GMT, error %d, %s\n", errno, strerror(errno));
		exit(EXIT_FAILURE);
	}

	size_t index = 0;
	size_t length = strftime(buffer + index, sizeof buffer, "%Y-%m-%d %H:%M:%S %Z ", &now_tm);

	if (length == 0) {
		fprintf(stderr, "Error while converting time to string, error %d, %s\n", errno,
				strerror(errno));
		exit(EXIT_FAILURE);
	}

	index += length;
	length = (size_t)snprintf(buffer + index, sizeof buffer - index, "[%s] [%5d] %s", tag,
			(int32_t)(thread_id() % 100000), prefix);
	index += length;

	length = (size_t)vsnprintf(buffer + index, sizeof buffer - index, format, args);
	index += length;

	if (index >= sizeof buffer) {
		fprintf(stderr, "Buffer overflow while creating log message\n");
		exit(EXIT_FAILURE);
	}

	if (error) {
		length = (size_t)snprintf(buffer + index, sizeof buffer - index, " (error %d: %s)", errno,
				strerror(errno));
		index += length;

		if (index >= sizeof buffer) {
			fprintf(stderr, "Buffer overflow while creating log message\n");
			exit(EXIT_FAILURE);
		}
	}

	if (index >= sizeof buffer) {
		fprintf(stderr, "Buffer overflow while creating log message\n");
		exit(EXIT_FAILURE);
	}

	buffer[index] = 0;

	pthread_mutex_lock(&log_mutex);
	bar_clear();
	fprintf(stderr, "%s\n", buffer);
	bar_draw();
	pthread_mutex_unlock(&log_mutex);
}

void
log_init(void)
{
	log_tty = isatty(STDERR_FILENO) == 1;
}

void
log_raw(const char *line)
{
	pthread_mutex_lock(&log_mutex);
	bar_clear();
	fprintf(stderr, "%s\n", line);
	bar_draw();
	pthread_mutex_unlock(&log_mutex);
}

void
log_bar(const char *bar)
{
	pthread_mutex_lock(&log_mutex);
	bar_clear();
	snprintf(log_bar_line, sizeof(log_bar_line), "%s", bar);
	bar_draw();
	pthread_mutex_unlock(&log_mutex);
}

void
log_bar_end(void)
{
	pthread_mutex_lock(&log_mutex);

	if (log_bar_line[0] != 0) {
		fputc('\n', stderr);
		log_bar_line[0] = 0;
	}

	pthread_mutex_unlock(&log_mutex);
}

///
/// Logs a debug message.
///
/// @param format  The format string for the debug message.
///
void
ver(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	log_line("VER", "", format, args, false);
	va_end(args);
}

///
/// Logs an informational message.
///
/// @param format  The format string for the informational message.
///
void
inf(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	log_line("INF", "", format, args, false);
	va_end(args);
}

///
/// Logs an error message.
///
/// @param format  The format string for the error message.
///
void
err(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	log_line("ERR", "", format, args, false);
	va_end(args);
}

///
/// Logs an error message and includes errno information.
///
/// @param format  The format string for the error message.
///
void
err_code(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	log_line("ERR", "", format, args, true);
	va_end(args);
}

///
/// Hex dump helper function. Feeds a hex dump of the given data to the given function line by line.
///
/// @param data    The data to be dumped.
/// @param len     The length of the data to be dumped.
/// @param output  The output function to be invoked for every line of the hex dump.
///
static void
hex_dump(const void *data, uint32_t len, void (*output)(const char *format, ...))
{
	uint32_t i, k;
	char line[4 + 16 * 3 + 1 + 16 + 1];

	for (i = 0; i < len; i += k) {
		sprintf(line, "%04x", i);

		for (k = 0; k < 16 && i + k < len; ++k) {
			uint8_t x = ((uint8_t *)data)[i + k];
			sprintf(line + 4 + k * 3, " %02x", x);
			line[4 + 16 * 3 + 1 + k] = (char)(x >= 32 && x <= 126 ? x : '.');
		}

		line[4 + 16 * 3 + 1 + k] = 0;

		while (k < 16) {
			strcpy(line + 4 + k * 3, "   ");
			++k;
		}

		line[4 + 16 * 3] = ' ';
		output("%s", line);
	}
}

///
/// Logs a debug hex dump of the given data.
///
/// @param data  The data to be dumped.
/// @param len   The length of the data to be dumped.
///
void
hex_dump_ver(const void *data, uint32_t len)
{
	hex_dump(data, len, ver);
}

///
/// Logs an informational hex dump of the given data.
///
/// @param data  The data to be dumped.
/// @param len   The length of the data to be dumped.
///
void
hex_dump_inf(const void *data, uint32_t len)
{
	hex_dump(data, len, inf);
}

///
/// Logs an error hex dump of the given data.
///
/// @param data  The data to be dumped.
/// @param len   The length of the data to be dumped.
///
void
hex_dump_err(const void *data, uint32_t len)
{
	hex_dump(data, len, err);
}

///
/// Log callback for the Aerospike client library. Receives log messages from the Aerospike client
/// and outputs them to our own log.
///
/// @param level   The severity level of the log message.
/// @param func    The client library function that issued the log message.
/// @param file    The source code file that contains the function.
/// @param line    The source code line that issued the log message.
/// @param format  The format string of the log message.
///
/// @result        Always `true`.
///
static bool
log_callback(as_log_level level, const char *func, const char *file, uint32_t line,
		const char *format, ...)
{
	char prefix[1000];

	if ((size_t)snprintf(prefix, sizeof prefix, "[%s:%d][%s] ", file, line,
			func) >= sizeof prefix) {
		fprintf(stderr, "Buffer overflow while creating client log prefix");
		exit(EXIT_FAILURE);
	}

	char *tag = "???";

	switch (level) {
	case AS_LOG_LEVEL_ERROR:
	case AS_LOG_LEVEL_WARN:
		tag = "ERR";
		break;

	case AS_LOG_LEVEL_INFO:
		tag = "INF";
		break;

	case AS_LOG_LEVEL_DEBUG:
	case AS_LOG_LEVEL_TRACE:
		tag = "VER";
		break;
	}

	va_list args;
	va_start(args, format);
	log_line(tag, prefix, format, args, false);
	va_end(args);
	return true;
}

///
/// Enables the Aerospike client log.
///
void
enable_client_log(void)
{
	// Its informational lines would break the JSON lines on a redirected
	// standard error. -v raises the level.
	as_log_set_level(AS_LOG_LEVEL_WARN);
	as_log_set_callback(log_callback);
}

///
/// A wrapper around `cf_malloc()` that exits on errors.
///
void *
safe_malloc(size_t size)
{
	void *mem = cf_malloc(size);

	if (mem == NULL) {
		err_code("Error while allocating %zu byte(s)", size);
		exit(EXIT_FAILURE);
	}

	return mem;
}

///
/// A wrapper around `cf_strdup()` that exits on errors.
///
char *
safe_strdup(const char *string)
{
	char *res = cf_strdup(string);

	if (res == NULL) {
		// Not the string itself, which can be a password.
		err_code("Error while duplicating a string of %zu bytes", strlen(string));
		exit(EXIT_FAILURE);
	}

	return res;
}

///
/// A wrapper around `pthread_mutex_lock()` that uses @ref mutex and that exits on errors.
///
void
safe_lock(void)
{
	if (pthread_mutex_lock(&mutex) != 0) {
		err_code("Error while locking mutex");
		exit(EXIT_FAILURE);
	}
}

///
/// A wrapper around `pthread_mutex_unlock()` that uses @ref mutex and that exits on errors.
///
void
safe_unlock(void)
{
	if (pthread_mutex_unlock(&mutex) != 0) {
		err_code("Error while unlocking mutex");
		exit(EXIT_FAILURE);
	}
}

/// How many bytes of 's' to keep for at most 'max', cut at the start of a
/// UTF-8 character.
static int
utf8_cut(const char *s, size_t max)
{
	size_t len = strnlen(s, max + 1);

	if (len <= max) {
		return (int)len;
	}

	len = max;

	// Back up over the continuation bytes of a character the cut would split.
	while (len > 0 && ((uint8_t)s[len] & 0xc0) == 0x80) {
		len--;
	}

	return (int)len;
}

///
/// Turns a string of digits into an unsigned 64-bit value.
///
/// @param string  The string of digits.
/// @param val     The output integer.
///
/// @result        `true`, if successful.
///
int
err_name_len(const char *s)
{
	return utf8_cut(s, ERR_NAME_MAX);
}

const char *
err_name_more(const char *s)
{
	return strnlen(s, ERR_NAME_MAX + 1) > ERR_NAME_MAX ? "..." : "";
}

bool
better_atoi(const char *string, uint64_t *val)
{
	if (*string < '0' || *string > '9') {
		return false;
	}

	char *end;

	errno = 0;
	*val = strtoul(string, &end, 10);
	return *end == 0 && errno == 0;
}

///
/// Parses a "YYYY-MM-DD_HH:MM:SS" date and time string (local time) into nanoseconds
/// since the epoch (GMT).
///
/// @param string  The date and time string.
/// @param nanos   The nanoseconds passed since the epoch.
///
/// @result        `true`, if successful.
///
bool
parse_date_time(const char *string, int64_t *nanos)
{
	if (verbose) {
		ver("Parsing date and time string %s", string);
	}

	time_t now = time(NULL);

	if (now == (time_t)-1) {
		err("Error while getting current time");
		return false;
	}

	struct tm local;

	if (localtime_r(&now, &local) == NULL) {
		err("Error while calculating local time");
		return false;
	}

	int32_t year;
	int32_t month;

	switch (strlen(string)) {
	case 10:
		// YYYY-MM-DD, missing time, assume 00:00:00
		if (sscanf(string, "%4d-%2d-%2d", &year, &month, &local.tm_mday) != 3 || year < 1900) {
			err("Date format error in %s", string);
			return false;
		}

		local.tm_year = year - 1900;
		local.tm_mon = month - 1;
		local.tm_hour = 0;
		local.tm_sec = 0;
		local.tm_min = 0;
		break;

	case 8:
		// HH:MM:SS, missing date, assume today's date
		if (sscanf(string, "%2d:%2d:%2d", &local.tm_hour, &local.tm_min, &local.tm_sec) != 3) {
			err("Time format error in %s", string);
			return false;
		}

		break;

	case 19:
		// YYYY-MM-DD_HH:MM:SS
		if (sscanf(string, "%4d-%2d-%2d_%2d:%2d:%2d",
				&year, &month, &local.tm_mday, &local.tm_hour, &local.tm_min,
				&local.tm_sec) != 6 || year < 1900) {
			err("Date/time format error in %s", string);
			return false;
		}

		local.tm_year = year - 1900;
		local.tm_mon = month - 1;
		break;

	default:
		return false;
	}

	time_t secs = mktime(&local);

	if (secs == (time_t)-1) {
		err("Error while calculating epoch time");
		return false;
	}

	*nanos = (int64_t)secs * 1000000000;
	return true;
}

///
/// Converts the given nanoseconds since the epoch (GMT) into a "YYYY-MM-DD_HH:MM:SS"
/// date and time string (local time).
///
/// @param nanos   The nanoseconds to be converted.
/// @param buffer  The output buffer to receive the converted result.
/// @param size    The size of the output buffer.
///
/// @result        `true`, if successful.
///
bool
format_date_time(int64_t nanos, char *buffer, size_t size)
{
	time_t gmt = (time_t)(nanos / 1000000000);
	struct tm local;

	if (localtime_r(&gmt, &local) == NULL) {
		err("Error while calculating local time");
		return false;
	}

	if (strftime(buffer, size, "%Y-%m-%d %H:%M:%S %Z", &local) == 0) {
		err("Error while formatting local time");
		return false;
	}

	return true;
}

///
/// Removes space characters at the beginning and end of a string.
///
/// @param str  The string to be trimmed.
///
/// @result     A pointer to the beginning of the trimmed string.
///
char *
trim_string(char *str)
{
	size_t len = strlen(str);
	char *end = str + len - 1;

	while (end >= str && isspace(*end)) {
		--end;
	}

	*(end + 1) = 0;

	while (isspace(*str)) {
		++str;
	}

	return str;
}

///
/// Splits a string at the given split character into a vector of strings. Optionally trims
/// the resulting parts.
///
/// @param str    The string to be split.
/// @param split  The character to split at.
/// @param trim   Requests trimming of the resulting parts.
/// @param vec    The result vector to be populated.
///
void
split_string(char *str, char split, bool trim, as_vector *vec)
{
	char *prev = str;
	bool stop = false;

	while (!stop) {
		stop = *str == 0;

		if (*str == split || stop) {
			*str = 0;
			char *append = trim ? trim_string(prev) : prev;
			as_vector_append(vec, &append);
			prev = str + 1;
		}

		++str;
	}
}

///
/// Pretty-prints the given number of seconds.
///
/// @param seconds  The number of seconds to be pretty-printed.
/// @param buffer   The output buffer to receive the formatted result.
/// @param size     The size of the output buffer.
///
void
format_eta(int32_t seconds, char *buffer, size_t size)
{
	size_t length = 0;

	if (seconds > 100 * 86400) {
		length = (size_t)snprintf(buffer, size, "%s", ">100d");

		if (length >= size) {
			fprintf(stderr, "Buffer overflow while formatting days\n");
			exit(EXIT_FAILURE);
		}

		return;
	}

	if (seconds < 0) {
		seconds = 0;
	}

	int32_t divisors[] = { 86400, 3600, 60, 1 };
	char labels[] = { 'd', 'h', 'm', 's' };
	size_t index = 0;
	bool printed = false;

	for (uint32_t i = 0; i < 4; ++i) {
		int32_t val = seconds / divisors[i];

		if (val == 0 && !printed && i < 3) {
			continue;
		}

		seconds = seconds - val * divisors[i];
		length = (size_t)snprintf(buffer + index, size - index, "%d%c", val, labels[i]);
		index += length;

		if (index >= size) {
			fprintf(stderr, "Buffer overflow while formatting ETA\n");
			exit(EXIT_FAILURE);
		}

		printed = true;
	}
}

///
/// Obtains the node IDs of the cluster from the Aerospike client library. Optionally only
/// considers user-specified nodes.
///
/// The first pass just counts the nodes, the second pass actually gets their IDs.
///
/// @param clust         The Aerospike cluster.
/// @param node_specs    The IP addresses and ports of the user-specified nodes.
/// @param n_node_specs  The number of user-specified nodes. Zero means "give me all cluster nodes."
/// @param node_names    The created array of node IDs.
/// @param n_node_names  The number of elements in the created array.
///
void
get_node_names(as_cluster *clust, node_spec *node_specs, uint32_t n_node_specs,
		char (**node_names)[][AS_NODE_NAME_SIZE], uint32_t *n_node_names)
{
	as_nodes *nodes = as_nodes_reserve(clust);

	for (int32_t pass = 1; pass <= 2; ++pass) {
		*n_node_names = 0;

		for (uint32_t i = 0; i < nodes->size; ++i) {
			as_node *node = nodes->array[i];
			bool keep;

			if (n_node_specs == 0) {
				keep = true;
			} else {
				keep = false;
				as_address *addrs = node->addresses;

				for (uint32_t k = 0; !keep && k < node->address4_size; ++k) {
					as_address *addr = &addrs[k];
					struct sockaddr_in *v4 = (struct sockaddr_in *)&addr->addr;

					for (uint32_t m = 0; !keep && m < n_node_specs; ++m) {
						if (node_specs[m].family != AF_INET) {
							continue;
						}

						keep = v4->sin_addr.s_addr == node_specs[m].ver.v4.s_addr &&
								v4->sin_port == node_specs[m].port;

						if (keep && pass == 2 && verbose) {
							ver("Found node for %s:%d", node_specs[m].addr_string,
									ntohs(node_specs[m].port));
						}
					}
				}

				for (uint32_t k = 0; !keep && k < node->address6_size; ++k) {
					as_address *addr = &addrs[AS_ADDRESS4_MAX + k];
					struct sockaddr_in6 *v6 = (struct sockaddr_in6 *)&addr->addr;

					for (uint32_t m = 0; !keep && m < n_node_specs; ++m) {
						if (node_specs[m].family != AF_INET6) {
							continue;
						}

						keep = memcmp(&v6->sin6_addr, &node_specs[m].ver.v6, 16) == 0 &&
								v6->sin6_port == node_specs[m].port;

						if (keep && pass == 2 && verbose) {
							ver("Found node for %s:%d", node_specs[m].addr_string,
									ntohs(node_specs[m].port));
						}
					}
				}
			}

			if (keep) {
				if (pass == 2) {
					if (verbose) {
						ver("Adding node %s", node->name);
					}

					memcpy((**node_names)[*n_node_names], node->name, AS_NODE_NAME_SIZE);
				}

				++(*n_node_names);
			}
		}

		if (pass == 1) {
			*node_names = safe_malloc(*n_node_names * AS_NODE_NAME_SIZE);
		}
	}

	as_nodes_release(nodes);
}

///
/// Retrieves the given info value from the given node, parses it, and feeds the resulting
/// info key-value pairs to the given callback function.
///
/// @param as         The Aerospike client instance.
/// @param value      The info value to be retrieved.
/// @param node_name  The name of the node to be queried.
/// @param context    The opaque user-specified context for the callback.
/// @param callback   The callback to be invoked for each key-value pair.
/// @param kv_split   Indicates an info response of the form "<k1>=<v1>[;<k2>=<v2>[;...]]".
///
/// @result          `true`, if successful.
///
bool
get_info(aerospike *as, const char *value, const char *node_name, void *context,
		info_callback callback, bool kv_split)
{
	bool res = false;

	if (verbose) {
		ver("Getting info value %s for node %s", value, node_name);
	}

	as_node *node = as_node_get_by_name(as->cluster, node_name);

	if (node == NULL) {
		err("Node %s disappeared from the cluster", node_name);
		goto cleanup0;
	}

	as_policy_info policy;
	as_policy_info_init(&policy);
	policy.timeout = TIMEOUT;

	char *resp = NULL;
	as_error ae;

	if (aerospike_info_node(as, &ae, &policy, node, value, &resp) != AEROSPIKE_OK) {
		as_node_release(node);
		err("Error while retrieving info from node %s - code %d: %s at %s:%d", node_name, ae.code,
			ae.message, ae.file, ae.line);
		goto cleanup0;
	}

	as_node_release(node);

	if (verbose) {
		ver("Parsing info");
	}

	char *info = NULL;

	if (as_info_parse_single_response(resp, &info) != AEROSPIKE_OK) {
		err("Error while parsing single info response");
		goto cleanup1;
	}

	if (info[0] == 0) {
		// Empty result is a valid result
		return true;
	}

	char *clone = safe_strdup(info);
	as_vector info_vec;
	as_vector_inita(&info_vec, sizeof (void *), 25);

	split_string(info, ';', false, &info_vec);

	for (uint32_t i = 0; i < info_vec.size; ++i) {
		char *key;
		char *value;

		if (kv_split) {
			key = as_vector_get_ptr(&info_vec, i);
			char *equals = strchr(key, '=');

			if (equals == NULL) {
				err("Invalid info string %s (missing \"=\")", clone);
				goto cleanup2;
			}

			*equals = 0;
			value = equals + 1;
		} else {
			key = NULL;
			value = as_vector_get_ptr(&info_vec, i);
		}

		if (!callback(context, key, value)) {
			err("Info callback reports an error");
			goto cleanup2;
		}
	}

	res = true;

cleanup2:
	as_vector_destroy(&info_vec);
	cf_free(clone);

cleanup1:
	cf_free(resp);

cleanup0:
	return res;
}

///
/// Parses --prefer-racks, a comma-separated list of rack IDs, and adds each to as_conf
/// in order, unless as_conf is NULL.
///
/// @param str      The list.
/// @param as_conf  The client config to add the rack IDs to, or NULL to only check them.
///
/// @result         `false` and an error logged if an ID isn't a non-negative integer.
///
bool
parse_rack_ids(const char *str, as_config *as_conf)
{
	char *clone = safe_strdup(str);
	as_vector ids_v;
	bool ok = true;

	as_vector_inita(&ids_v, sizeof(char *), 16);
	split_string(clone, ',', true, &ids_v);

	for (uint32_t i = 0; i < ids_v.size; i++) {
		const char *id_str = as_vector_get_ptr(&ids_v, i);
		uint64_t id;

		if (! better_atoi(id_str, &id) || id > INT32_MAX) {
			err("Invalid rack ID %.*s%s in prefer-racks %.*s%s",
					err_name_len(id_str), id_str, err_name_more(id_str),
					err_name_len(str), str, err_name_more(str));
			ok = false;
			break;
		}

		if (as_conf != NULL) {
			as_config_add_rack_id(as_conf, (int)id);
		}
	}

	as_vector_destroy(&ids_v);
	cf_free(clone);

	return ok;
}

///
/// Parses --set, a comma-separated list of set names, into sets, a vector of
/// char[AS_SET_MAX_SIZE]. An empty list means all sets and adds none. A name
/// listed twice is added once.
///
/// @result  `false` and an error logged for an empty or too long name.
///
bool
parse_set_list(const char *str, as_vector *sets)
{
	if (str[0] == 0) {
		return true;
	}

	char *clone = safe_strdup(str);
	as_vector names_v;
	bool ok = true;

	as_vector_inita(&names_v, sizeof(char *), 16);
	split_string(clone, ',', true, &names_v);

	for (uint32_t i = 0; i < names_v.size; i++) {
		const char *name = as_vector_get_ptr(&names_v, i);
		size_t len = strlen(name);

		if (len == 0) {
			err("Empty set name in set list '%.*s%s'", err_name_len(str), str,
					err_name_more(str));
			ok = false;
			break;
		}

		if (len >= AS_SET_MAX_SIZE) {
			err("Set name %.*s%s is longer than %d characters",
					err_name_len(name), name, err_name_more(name),
					AS_SET_MAX_SIZE - 1);
			ok = false;
			break;
		}

		if (! set_list_has(sets, name)) {
			char set[AS_SET_MAX_SIZE] = { 0 };

			memcpy(set, name, len);
			as_vector_append(sets, set);
		}
	}

	as_vector_destroy(&names_v);
	cf_free(clone);

	return ok;
}

///
/// Whether set is one of sets.
///
bool
set_list_has(const as_vector *sets, const char *set)
{
	for (uint32_t i = 0; i < sets->size; i++) {
		if (strcmp(as_vector_get((as_vector *)sets, i), set) == 0) {
			return true;
		}
	}

	return false;
}

///
/// Writes the sets as a comma-separated list, or "[all]" for none, cut short
/// to fit size.
///
void
format_set_list(const as_vector *sets, char *buf, size_t size)
{
	if (sets->size == 0) {
		snprintf(buf, size, "[all]");
		return;
	}

	size_t off = 0;

	buf[0] = 0;

	for (uint32_t i = 0; i < sets->size && off < size; i++) {
		int n = snprintf(buf + off, size - off, "%s%s", i == 0 ? "" : ",",
				(const char *)as_vector_get((as_vector *)sets, i));

		if (n < 0) {
			break;
		}

		off += (size_t)n;
	}
}

///
/// Whether a server build string, such as "5.2.0.7", is at least major.minor.
/// An unparsable build counts as too old.
///
bool
build_at_least(const char *build, uint32_t major, uint32_t minor)
{
	char *end;
	unsigned long b_major = strtoul(build, &end, 10);

	if (end == build || *end != '.') {
		return false;
	}

	const char *p = end + 1;
	unsigned long b_minor = strtoul(p, &end, 10);

	if (end == p) {
		return false;
	}

	return b_major > major || (b_major == major && b_minor >= minor);
}

static bool
build_callback(void *context, const char *key, const char *value)
{
	(void)key;
	as_strncpy(context, value, BUILD_SIZE);
	return true;
}

///
/// Checks that every node runs Aerospike Database 5.2 or later, the first
/// with filter expressions, which a scan of more than one set needs.
///
/// @result  `false` and an error logged if a node is older, or its build
///          can't be read.
///
bool
check_set_list_servers(aerospike *as, char (*node_names)[][AS_NODE_NAME_SIZE],
		uint32_t n_node_names)
{
	for (uint32_t i = 0; i < n_node_names; i++) {
		char build[BUILD_SIZE] = { 0 };

		if (! get_info(as, "build", (*node_names)[i], build, build_callback,
				false)) {
			err("Error while getting the build of node %s", (*node_names)[i]);
			return false;
		}

		if (! build_at_least(build, 5, 2)) {
			err("-s with more than one set needs Aerospike Database 5.2 or "
					"later, and node %s runs %s. Validate one set at a time, "
					"or leave out -s to validate every set.",
					(*node_names)[i], build);
			return false;
		}
	}

	return true;
}

///
/// A filter expression that passes the records of any of the sets: set_name()
/// == set for one set, an "or" of those for more. Returns NULL for no sets.
/// The caller destroys it with as_exp_destroy().
///
as_exp *
set_filter_exp(const as_vector *sets)
{
	uint32_t n_sets = sets->size;

	if (n_sets == 0) {
		return NULL;
	}

	// 3 entries for each set_name() == set, and the "or" and its end marker.
	uint32_t n_entries = 3 * n_sets + (n_sets > 1 ? 2 : 0);
	as_exp_entry *table = safe_malloc(n_entries * sizeof(as_exp_entry));
	uint32_t ix = 0;

	if (n_sets > 1) {
		table[ix++] = (as_exp_entry){ .op = _AS_EXP_CODE_OR };
	}

	for (uint32_t i = 0; i < n_sets; i++) {
		as_exp_entry eq[] = {
			as_exp_cmp_eq(as_exp_set_name(),
					as_exp_str(as_vector_get((as_vector *)sets, i)))
		};

		memcpy(table + ix, eq, sizeof(eq));
		ix += 3;
	}

	if (n_sets > 1) {
		table[ix++] = (as_exp_entry){ .op = _AS_EXP_CODE_END_OF_VA_ARGS };
	}

	as_exp *exp = as_exp_compile(table, ix);

	cf_free(table);
	return exp;
}

///
/// Applies --tls-name and --prefer-racks, either of which can be NULL: the
/// default TLS name goes on each host that doesn't give one, and with rack IDs
/// the client is rack aware and the scan prefers those racks.
///
void
set_client_options(as_config *as_conf, as_policy_scan *policy,
		const char *tls_name, const char *prefer_racks)
{
	if (tls_name != NULL) {
		set_default_tls_name(as_conf, tls_name);
	}

	if (prefer_racks != NULL) {
		as_conf->rack_aware = true;
		parse_rack_ids(prefer_racks, as_conf);
		policy->replica = AS_POLICY_REPLICA_PREFER_RACK;
	}
}

///
/// Has the client send each server "1,asvalidation-<version>,<user>" as its
/// user agent, in place of "1,c-<client version>,<user>". The user is the one
/// as_conf logs in with, or "unknown" for none, as with PKI, where the server
/// takes the user from the certificate.
///
/// Replaces aerospike_client_version, so print that before.
///
/// @param as_conf       The client configuration, with its user and auth mode.
/// @param tool_version  This tool's version. What follows its first "-" is the
///                      build, and isn't sent.
///
void
set_user_agent(as_config *as_conf, const char *tool_version)
{
	static char version[32];
	char user[AS_USER_SIZE] = "unknown";

	snprintf(version, sizeof(version), "%.*s",
			(int)strcspn(tool_version, "-"), tool_version);
	aerospike_client_language = "asvalidation";
	aerospike_client_version = version;

	if (as_conf->user[0] != 0 && as_conf->auth_mode != AS_AUTH_PKI) {
		// The server refuses a longer user agent, and the client would log
		// that and send it again each second.
		size_t used = strlen("1,asvalidation-,") + strlen(version);

		snprintf(user, sizeof(user), "%.*s",
				utf8_cut(as_conf->user, USER_AGENT_MAX - used), as_conf->user);
	}

	as_config_set_app_id(as_conf, user);
}

///
/// Gives each host of as_conf that has no TLS name the given one.
///
void
set_default_tls_name(as_config *as_conf, const char *tls_name)
{
	for (uint32_t i = 0; i < as_conf->hosts->size; i++) {
		as_host *host = as_vector_get(as_conf->hosts, i);

		if (host->tls_name == NULL) {
			host->tls_name = cf_strdup(tls_name);
		}
	}
}
