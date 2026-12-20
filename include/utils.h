/*
 * Aerospike Utility Functions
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

#include <shared.h>

#define IO_BUF_SIZE (1024 * 1024 * 16)      ///< We do I/O in blocks of this size.
#define ETA_BUF_SIZE (4 + 3 + 3 + 3 + 1)    ///< The buffer size for pretty-printing an ETA.
#define BUILD_SIZE 64                       ///< The buffer size for a server build string.


#define IP_ADDR_SIZE 111 ///< The maximal size of an IPv4 or IPv6 address string +
						///  maximum size of a X509 common name (including the
                        ///  terminating NUL).

///
/// The callback invoked by the get_info() function to parse info key-value pairs.
///
/// @param context  The opaque user-specified context.
/// @param key      The key of the current key-value pair.
/// @param value    The corresponding value.
///
/// @result         `true`, if successful.
///
typedef bool (*info_callback)(void *context, const char *key, const char *value);

///
/// The callback context passed to get_info() when parsing the namespace object count and
/// replication factor.
///
typedef struct {
	uint64_t count;     ///< The object count.
	uint32_t factor;    ///< The replication factor.
} ns_count_context;

///
/// The callback context passed to get_info() when parsing the set object count.
///
typedef struct {
	const char *ns;          ///< The namespace in which we are interested.
	const as_vector *sets;   ///< The sets in which we are interested.
	uint64_t count;          ///< The object count;
} set_count_context;

///
/// Encapsulates the IP address and port of a cluster node.
///
typedef struct {
	char addr_string[IP_ADDR_SIZE];   ///< The IP address as a string.
	sa_family_t family;               ///< The address family of the IP address.
	union {                           ///< The IPv4 / IPv6 address in network byte order.
		struct in_addr v4;
		struct in6_addr v6;
	} ver;
	in_port_t port;                   ///< The port in network byte order.
	char *tls_name_str;		  ///< TLS_NAME for server node.
} node_spec;

extern bool verbose;
extern bool log_tty;

extern void ver(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void inf(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void err(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void err_code(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
// Sets log_tty from standard error.
extern void log_init(void);
// Writes a line as it is, without a timestamp.
extern void log_raw(const char *line);
// Draws the progress bar in place on the terminal's last line, replacing the
// one drawn before. Log lines written meanwhile appear above it.
extern void log_bar(const char *bar);
// Ends the bar's line, so the next line starts below it.
extern void log_bar_end(void);
extern void hex_dump_ver(const void *data, uint32_t len);
extern void hex_dump_inf(const void *data, uint32_t len);
extern void hex_dump_err(const void *data, uint32_t len);
extern void enable_client_log(void);
extern void *safe_malloc(size_t size);
extern char *safe_strdup(const char *string);
extern void safe_lock(void);
extern void safe_unlock(void);
extern bool better_atoi(const char *string, uint64_t *val);

/// The most bytes of user input an error names: a log line holds 10000.
#define ERR_NAME_MAX 200

/// How many bytes of 's' to name in an error: at most ERR_NAME_MAX, cut at
/// the start of a UTF-8 character. Use with "%.*s%s" and err_name_more().
extern int err_name_len(const char *s);

/// "..." when err_name_len() cut 's', else "".
extern const char *err_name_more(const char *s);
extern bool parse_date_time(const char *string, int64_t *nanos);
extern bool format_date_time(int64_t nanos, char *buffer, size_t size);
extern char *trim_string(char *str);
extern void split_string(char *str, char split, bool trim, as_vector *vec);
extern bool parse_rack_ids(const char *str, as_config *as_conf);
extern bool parse_set_list(const char *str, as_vector *sets);
extern bool set_list_has(const as_vector *sets, const char *set);
extern void format_set_list(const as_vector *sets, char *buf, size_t size);
extern struct as_exp *set_filter_exp(const as_vector *sets);
extern bool build_at_least(const char *build, uint32_t major, uint32_t minor);
extern bool check_set_list_servers(aerospike *as,
		char (*node_names)[][AS_NODE_NAME_SIZE], uint32_t n_node_names);
extern void set_default_tls_name(as_config *as_conf, const char *tls_name);
extern void set_client_options(as_config *as_conf, as_policy_scan *policy,
		const char *tls_name, const char *prefer_racks);
extern void format_eta(int32_t seconds, char *buffer, size_t size);
extern void get_node_names(as_cluster *clust, node_spec *node_specs, uint32_t n_node_specs,
		char (**node_names)[][AS_NODE_NAME_SIZE], uint32_t *n_node_names);
extern bool get_info(aerospike *as, const char *value, const char *node_name, void *context,
		info_callback callback, bool kv_split);
extern bool get_migrations(aerospike *as, char (*node_names)[][AS_NODE_NAME_SIZE],
		uint32_t n_node_names, uint64_t *mig_count);

