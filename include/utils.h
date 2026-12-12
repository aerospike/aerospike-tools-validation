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
#define STACK_BUF_SIZE (1024 * 16)          ///< The size limit for stack-allocated buffers.
#define ETA_BUF_SIZE (4 + 3 + 3 + 3 + 1)    ///< The buffer size for pretty-printing an ETA.


///
/// Allocates a buffer. Buffers smaller than @ref STACK_BUF_SIZE are allocated on the stack.
///
#define buffer_init(_sz) (_sz <= STACK_BUF_SIZE ? alloca(_sz) : safe_malloc(_sz))

///
/// Frees an allocated buffer. Buffers smaller than @ref STACK_BUF_SIZE are ignored, as they
/// are freed automatically.
///
#define buffer_free(_buf, _sz) do {     \
	if (_sz > STACK_BUF_SIZE) {         \
		cf_free(_buf);                  \
	}                                   \
} while (false);

///
/// '\'-escapes a string. Measures the size of the result, allocates a buffer, then escapes.
///
#define escape(_str) escape_space(_str, alloca(escape_space(_str, NULL).len)).str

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
	const char *ns;     ///< The namespace in which we are interested.
	const char *set;    ///< The set in which we are interested.
	uint64_t count;     ///< The object count;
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

///
/// Encapsulates an (output buffer, length) pair for escape_space() and unescape_space().
///
typedef struct {
	char *str;  ///< The output buffer.
	size_t len; ///< The length.
} esc_res;

extern bool verbose;

extern void ver(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void inf(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void err(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void err_code(const char *format, ...) __attribute__ ((format (printf, 1, 2)));
extern void hex_dump_ver(const void *data, uint32_t len);
extern void hex_dump_inf(const void *data, uint32_t len);
extern void hex_dump_err(const void *data, uint32_t len);
extern void enable_client_log(void);
extern void *safe_malloc(size_t size);
extern char *safe_strdup(const char *string);
extern void safe_lock(void);
extern void safe_unlock(void);
extern bool better_atoi(const char *string, uint64_t *val);
extern bool parse_date_time(const char *string, int64_t *nanos);
extern bool format_date_time(int64_t nanos, char *buffer, size_t size);
extern esc_res escape_space(const char *source, char *dest);
extern esc_res unescape_space(const char *source, char *dest);
extern char *trim_string(char *str);
extern void split_string(char *str, char split, bool trim, as_vector *vec);
extern void format_eta(int32_t seconds, char *buffer, size_t size);
extern void get_node_names(as_cluster *clust, node_spec *node_specs, uint32_t n_node_specs,
		char (**node_names)[][AS_NODE_NAME_SIZE], uint32_t *n_node_names);
extern bool get_info(aerospike *as, const char *value, const char *node_name, void *context,
		info_callback callback, bool kv_split);
extern bool get_migrations(aerospike *as, char (*node_names)[][AS_NODE_NAME_SIZE],
		uint32_t n_node_names, uint64_t *mig_count);

#define LIKELY(x) __builtin_expect(!!(x), 1)    ///< Marks an expression that is likely true.

///
/// A wrapper around `fprintf()` that counts the bytes that were written.
///
/// @param bytes   Increased by the number of bytes written.
/// @param fd      The file descriptor to write to.
/// @param format  The format string for `fprintf()`.
///
/// @result        The result returned by `fprintf()`.
///
static inline int32_t
fprintf_bytes(uint64_t *bytes, FILE *fd, const char *format, ...)
{
	va_list args;
	va_start(args, format);
	int32_t res = fd != NULL ? vfprintf(fd, format, args) : vsnprintf(NULL, 0, format, args);
	va_end(args);

	if (LIKELY(res != EOF)) {
		*bytes += (uint64_t)res;
	}

	return res;
}

///
/// A wrapper around `fwrite()` that counts the bytes that were written.
///
/// @param bytes   Increased by the number of bytes written.
/// @param data    The data to be written.
/// @param len     The size of an individual data chunk to be written.
/// @param num     The number of data chunks to be written.
/// @param fd      The file descriptor to write to.
///
/// @result        The result returned by `fwrite()`.
///
static inline size_t
fwrite_bytes(uint64_t *bytes, const void *data, size_t len, size_t num, FILE *fd)
{
	size_t res = fd != NULL && len > 0 ? fwrite(data, len, num, fd) : num;

	if (LIKELY(res == num)) {
		*bytes += num * len;
	}

	return res;
}
