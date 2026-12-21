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

//==========================================================
// Includes.
//

#include <password.h>

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>

#include <aerospike/aerospike.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_b64.h>

#include <sa_client.h>

#include <utils.h>


//==========================================================
// Typedefs & constants.
//

// A CA file larger than this isn't one.
#define CA_FILE_MAX (1024 * 1024)

// How many lines of a TLS key file to look for "ENCRYPTED" in. Certificates can
// come before the key.
#define KEY_LINES_MAX 10000


//==========================================================
// Local helpers.
//

// An integer from 1 to max, in digits only.
static bool
parse_positive(const char *str, uint64_t max, uint64_t *val)
{
	return better_atoi(str, val) && *val >= 1 && *val <= max;
}

// Copies len bytes, which needn't end in a NUL, and adds one.
static char *
copy_n(const char *str, size_t len)
{
	char *copy = safe_malloc(len + 1);

	memcpy(copy, str, len);
	copy[len] = 0;
	return copy;
}

// Zeroes a buffer that held a password, in a way the compiler can't drop.
static void
wipe(void *buf, size_t size)
{
	volatile uint8_t *p = buf;

	for (size_t i = 0; i < size; i++) {
		p[i] = 0;
	}
}

static void
wipe_free(void *buf, size_t size)
{
	if (buf != NULL) {
		wipe(buf, size);
		cf_free(buf);
	}
}

static bool
parse_port(const char *str, char **port)
{
	uint64_t n;

	if (! parse_positive(str, 65535, &n)) {
		return false;
	}

	char buf[8];

	snprintf(buf, sizeof(buf), "%u", (uint32_t)n);
	*port = copy_n(buf, strlen(buf));
	return true;
}

// Whether host is an IPv6 address, with or without a zone, such as
// fe80::1%eth0. The zone is checked when it's looked up.
static bool
is_ipv6(const char *host, size_t len)
{
	const char *zone = memchr(host, '%', len);
	size_t addr_len = zone != NULL ? (size_t)(zone - host) : len;
	char buf[INET6_ADDRSTRLEN];
	struct in6_addr addr;

	if (addr_len >= sizeof(buf) || (zone != NULL && addr_len + 1 == len)) {
		return false;
	}

	memcpy(buf, host, addr_len);
	buf[addr_len] = 0;
	return inet_pton(AF_INET6, buf, &addr) == 1;
}

// Splits "host[:port]" or "[ipv6][:port]". An IPv6 address without brackets has
// no port. On failure, sets nothing.
static bool
parse_address(const char *address, char **host, char **port)
{
	bool bracketed = address[0] == '[';
	const char *start = bracketed ? address + 1 : address;
	const char *end;
	const char *port_str = NULL;

	if (bracketed) {
		end = strchr(start, ']');

		if (end == NULL || (end[1] != 0 && end[1] != ':')) {
			return false;
		}

		if (end[1] == ':') {
			port_str = end + 2;
		}
	}
	else {
		const char *colon = strchr(address, ':');

		end = address + strlen(address);

		if (colon != NULL && strchr(colon + 1, ':') == NULL) {
			end = colon;
			port_str = colon + 1;
		}
	}

	size_t len = (size_t)(end - start);

	if (len == 0 || ((bracketed || memchr(start, ':', len) != NULL) &&
			! is_ipv6(start, len))) {
		return false;
	}

	if (port_str != NULL && ! parse_port(port_str, port)) {
		return false;
	}

	*host = copy_n(start, len);
	return true;
}

// Reads at most max bytes of a file into a buffer of max + 1 bytes. Returns
// NULL, with the error logged, if it can't be read.
static char *
read_file(const char *path, const char *what, size_t max, size_t *len)
{
	FILE *fh = fopen(path, "r");

	if (fh == NULL) {
		err_code("error while opening %s file %s", what, path);
		return NULL;
	}

	// Unbuffered, so no copy is left in a buffer fclose() frees unwiped.
	setvbuf(fh, NULL, _IONBF, 0);

	char *buf = safe_malloc(max + 1);
	size_t n = fread(buf, 1, max, fh);

	if (ferror(fh)) {
		err_code("error while reading %s file %s", what, path);
		fclose(fh);
		wipe_free(buf, max + 1);
		return NULL;
	}

	fclose(fh);
	buf[n] = 0;
	*len = n;
	return buf;
}

// Checks a password that was found, the first 'len' bytes of a buffer of 'size'
// bytes, and returns a copy of just those bytes. The buffer is wiped and freed
// either way. 'source' and 'name' say where it's from.
static char *
checked(char *pw, size_t len, size_t size, const char *what, size_t max_len,
		const char *source, const char *name)
{
	const char *why = len == 0 ? "empty" :
			memchr(pw, 0, len) != NULL ? "not text: it has a NUL byte" : NULL;

	if (why != NULL) {
		err("the %s from %s%s is %s", what, source, name, why);
	}
	else if (len > max_len) {
		err("the %s from %s%s is longer than %zu bytes", what, source, name,
				max_len);
	}
	else {
		char *copy = copy_n(pw, len);

		wipe_free(pw, size);
		return copy;
	}

	wipe_free(pw, size);
	return NULL;
}

static const char *
from_env(const char *var, const char *what)
{
	const char *pw = getenv(var);

	if (pw == NULL) {
		err("missing %s environment variable %s", what, var);
		return NULL;
	}

	if (pw[0] == 0) {
		err("empty %s environment variable %s", what, var);
		return NULL;
	}

	return pw;
}

static char *
from_file(const char *path, const char *what, size_t max_len, bool first_line)
{
	// Enough to see that a password is too long, even with its line end.
	size_t len;
	char *pw = read_file(path, what, max_len + 3, &len);

	if (pw == NULL) {
		return NULL;
	}

	if (first_line) {
		size_t n = 0;

		// Past a NUL, which checked() refuses.
		while (n < len && pw[n] != '\n' && pw[n] != '\r') {
			n++;
		}

		len = n;
	}
	else if (len != 0 && pw[len - 1] == '\n') {
		len--;

		if (len != 0 && pw[len - 1] == '\r') {
			len--;
		}
	}

	pw[len] = 0;
	return checked(pw, len, max_len + 4, what, max_len, "file ", path);
}

// 'source' and 'name' say where the base64 is from.
static char *
from_b64(const char *b64, const char *what, size_t max_len, const char *source,
		const char *name)
{
	size_t raw_len = strlen(b64);
	size_t encoded_len = (max_len + 3) / 3 * 4;

	// Anything longer than this, line ends included, decodes to more than
	// max_len bytes, and a lot more could overflow the decoder's size.
	if (raw_len > 2 * encoded_len + 64) {
		err("the %s from %s%s is longer than %zu bytes", what, source, name,
				max_len);
		return NULL;
	}

	char *clean = safe_malloc(raw_len + 1);
	uint32_t n = 0;

	// base64 wraps its output in lines.
	for (const char *p = b64; *p != 0; p++) {
		if (*p != '\n' && *p != '\r') {
			clean[n++] = *p;
		}
	}

	uint32_t len = 0;
	size_t size = cf_b64_decoded_buf_size(n) + 1;
	char *pw = safe_malloc(size);

	if (n != 0 && ! cf_b64_validate_and_decode(clean, n, (uint8_t *)pw, &len)) {
		err("the %s from %s%s isn't valid base64", what, source, name);
		wipe_free(clean, raw_len + 1);
		wipe_free(pw, size);
		return NULL;
	}

	wipe_free(clean, raw_len + 1);

	// "echo password | base64" encodes the line end too.
	if (len != 0 && pw[len - 1] == '\n') {
		len--;
	}

	pw[len] = 0;
	return checked(pw, len, size, what, max_len, source, name);
}

// The agent client's log. Its lines hold nothing of the password, but one can
// quote the agent's own error, which could hold anything.
static void __attribute__ ((format (printf, 1, 2)))
agent_log(const char *format, ...)
{
	char line[512];
	va_list args;

	va_start(args, format);
	vsnprintf(line, sizeof(line), format, args);
	va_end(args);

	for (char *p = line; *p != 0; p++) {
		if ((uint8_t)*p < ' ' || *p == 0x7f) {
			*p = '?';
		}
	}

	err("Secret Agent: %s", strncmp(line, "ERR: ", 5) == 0 ? line + 5 : line);
}

static char *
from_agent(const char *path, const char *what, size_t max_len,
		const sa_config *sa)
{
	// Its settings may be in the file that was skipped, and without them the
	// password could go to another agent, or without TLS.
	if (sa->skipped_file != NULL) {
		err("not asking the Secret Agent for the %s %s, because config file %s "
				"was skipped", what, path, sa->skipped_file);
		return NULL;
	}

	sa_cfg cfg;

	sa_cfg_init(&cfg);
	cfg.addr = sa->host;
	cfg.port = sa->port;
	cfg.timeout = sa->timeout_ms;

	if (sa->ca_file != NULL) {
		size_t len;

		cfg.tls.ca_string = read_file(sa->ca_file, "Secret Agent CA",
				CA_FILE_MAX + 1, &len);

		if (cfg.tls.ca_string == NULL) {
			return NULL;
		}

		// Its later certificates would be lost.
		if (len > CA_FILE_MAX) {
			err("the Secret Agent CA file %s is larger than %d bytes",
					sa->ca_file, CA_FILE_MAX);
			cf_free(cfg.tls.ca_string);
			return NULL;
		}

		cfg.tls.enabled = true;
	}

	sa_client client;
	uint8_t *secret = NULL;
	size_t len = 0;

	sa_client_init(&client, &cfg);
	sa_set_log_function(agent_log);

	// The client writes to the agent's socket with write(), which raises
	// SIGPIPE if the agent has closed it. That must be an error, not the end.
	void (*pipe_handler)(int) = signal(SIGPIPE, SIG_IGN);
	sa_err res = sa_secret_get_bytes(&client, path, &secret, &len);

	signal(SIGPIPE, pipe_handler);
	cf_free(cfg.tls.ca_string);

	if (res.code != SA_OK) {
		err("could not get the %s %s from the Secret Agent at %s port %s", what,
				path, sa->host, sa->port);
		return NULL;
	}

	// The client allocated it, so it's freed here rather than by checked().
	char *pw = copy_n((const char *)secret, len);

	wipe(secret, len);
	free(secret);
	return checked(pw, len, len + 1, what, max_len, "", path);
}

// Whether the PEM key file needs no password: it can be read, and holds neither
// an "ENCRYPTED PRIVATE KEY" nor an "ENCRYPTED" Proc-Type header. Logs why if
// not. Only a regular file is read, and only its first lines: a device can be
// endless, and a FIFO can block.
static bool
key_is_plain(const char *path)
{
	// O_NONBLOCK, so that opening a FIFO doesn't wait for its writer.
	int fd = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
	struct stat st;
	FILE *fp = NULL;

	if (fd < 0 || fstat(fd, &st) != 0 ||
			(S_ISREG(st.st_mode) && (fp = fdopen(fd, "r")) == NULL)) {
		err("Can't open the TLS key file %.*s%s: %s", err_name_len(path), path,
				err_name_more(path), strerror(errno));

		if (fd >= 0) {
			close(fd);
		}

		return false;
	}

	if (fp == NULL) {
		close(fd);
		err("No TLS key password was given, and the TLS key file %.*s%s isn't a "
				"regular file, so it isn't read to see whether it needs one",
				err_name_len(path), path, err_name_more(path));
		return false;
	}

	char line[256];
	bool encrypted = false;

	for (uint32_t i = 0; i < KEY_LINES_MAX && ! encrypted &&
			fgets(line, sizeof(line), fp) != NULL; i++) {
		encrypted = strstr(line, "ENCRYPTED") != NULL;
	}

	bool failed = ferror(fp) != 0;

	if (failed) {
		err("Can't read the TLS key file %.*s%s: %s", err_name_len(path), path,
				err_name_more(path), strerror(errno));
	}
	else if (encrypted) {
		err("No TLS key password was typed, or there is no terminal to type it "
				"on");
	}

	fclose(fp);
	return ! failed && ! encrypted;
}

// password_set_config(), which wipes what this leaves in 'config' if it fails.
static bool
set_config(as_config *config, const char *user, const char *pw,
		as_config_tls *tls, const sa_config *sa)
{
	if (user != NULL) {
		bool ask = strcmp(pw, DEFAULTPASSWORD) == 0;
		char *password = ask ? password_ask("Enter Password: ", "password") :
				password_find(pw, "password", AS_PASSWORD_SIZE - 1, false, sa);

		if (password == NULL) {
			return false;
		}

		// With no terminal, getpass() can read standard input, and return
		// nothing at its end.
		if (ask && password[0] == 0) {
			err("No password was typed, or there is no terminal to type it on");
			password_free(password);
			return false;
		}

		bool set = as_config_set_user(config, user, password);

		password_free(password);

		if (! set) {
			err("Invalid password for user name `%s`", user);
			return false;
		}
	}

	if (tls->keyfile != NULL && tls->keyfile_pw != NULL) {
		bool ask = strcmp(tls->keyfile_pw, DEFAULTPASSWORD) == 0;
		char *password = ask ?
				password_ask("Enter TLS-Keyfile Password: ", "TLS key password") :
				password_find(tls->keyfile_pw, "TLS key password",
						TLS_KEY_PASSWORD_MAX, true, sa);

		if (password == NULL) {
			return false;
		}

		// An empty answer is no terminal, or standard input already read to
		// its end, as with --recheck -. A key that isn't encrypted needs no
		// password, as in 2.4: the key is loaded without one.
		if (ask && password[0] == 0) {
			password_free(password);
			password = NULL;

			if (! key_is_plain(tls->keyfile)) {
				return false;
			}
		}

		// The value it replaces can be the password itself.
		password_free(tls->keyfile_pw);
		tls->keyfile_pw = password;
	}

	return true;
}


//==========================================================
// Public API.
//

char *DEFAULTPASSWORD = "SomeDefaultRandomPassword";

void
sa_config_init(sa_config *sa)
{
	sa->host = safe_strdup(SA_DEFAULT_HOST);
	sa->port = safe_strdup(SA_DEFAULT_PORT);
	sa->timeout_ms = SA_DEFAULT_TIMEOUT_MS;
	sa->ca_file = NULL;
	sa->skipped_file = NULL;
}

void
sa_config_destroy(sa_config *sa)
{
	cf_free(sa->host);
	cf_free(sa->port);
	cf_free(sa->ca_file);
	cf_free(sa->skipped_file);
	memset(sa, 0, sizeof(*sa));
}

void
sa_config_note_skipped(sa_config *sa, const char *path)
{
	if (sa->skipped_file == NULL) {
		sa->skipped_file = copy_n(path, strlen(path));
	}
}

const char *
sa_config_set_address(sa_config *sa, const char *address, const char *port)
{
	char *new_host = NULL;
	char *address_port = NULL;
	char *new_port = NULL;

	if (address != NULL && ! parse_address(address, &new_host, &address_port)) {
		return "sa-address";
	}

	if (port != NULL && ! parse_port(port, &new_port)) {
		cf_free(new_host);
		cf_free(address_port);
		return "sa-port";
	}

	if (new_port == NULL) {
		new_port = address_port;
	}
	else {
		cf_free(address_port);
	}

	if (new_host != NULL) {
		cf_free(sa->host);
		sa->host = new_host;
	}

	if (new_port != NULL) {
		cf_free(sa->port);
		sa->port = new_port;
	}

	return NULL;
}

bool
sa_config_set_timeout(sa_config *sa, const char *timeout_ms)
{
	uint64_t n;

	if (! parse_positive(timeout_ms, INT_MAX, &n)) {
		return false;
	}

	sa->timeout_ms = (int)n;
	return true;
}

bool
sa_config_set_ca_file(sa_config *sa, const char *path)
{
	if (path[0] == 0) {
		return false;
	}

	cf_free(sa->ca_file);
	sa->ca_file = safe_strdup(path);
	return true;
}

const char *
sa_config_expected(const char *option)
{
	if (strcasecmp(option, "sa-address") == 0) {
		return "<host>[:<port>] or [<ipv6>][:<port>]";
	}

	if (strcasecmp(option, "sa-port") == 0) {
		return "an integer from 1 to 65535";
	}

	if (strcasecmp(option, "sa-timeout") == 0) {
		return "an integer from 1 to 2147483647";
	}

	return "a path to a CA certificate file";
}

char *
password_find(const char *value, const char *what, size_t max_len,
		bool first_line, const sa_config *sa)
{
	static const struct {
		const char *prefix;
		const char *needs;
	} forms[] = {
		{ "env:", "a variable name" },
		{ "env-b64:", "a variable name" },
		{ "b64:", "a base64 value" },
		{ "file:", "a path" },
		{ SA_SECRETS_PATH_REFIX, "a secret's name" }
	};

	enum { ENV, ENV_B64, B64, FILE_PATH, SECRET, N_FORMS };

	for (int i = 0; i < N_FORMS; i++) {
		size_t prefix_len = strlen(forms[i].prefix);

		if (strncmp(value, forms[i].prefix, prefix_len) != 0) {
			continue;
		}

		const char *arg = value + prefix_len;

		if (arg[0] == 0) {
			err("%s needs %s, for the %s", forms[i].prefix, forms[i].needs,
					what);
			return NULL;
		}

		switch (i) {
		case ENV:
		case ENV_B64: {
			const char *var = from_env(arg, what);

			if (var == NULL) {
				return NULL;
			}

			if (i == ENV_B64) {
				return from_b64(var, what, max_len, "environment variable ", arg);
			}

			size_t var_len = strlen(var);

			return checked(copy_n(var, var_len), var_len, var_len + 1, what,
					max_len, "environment variable ", arg);
		}
		case B64:
			return from_b64(arg, what, max_len, "the b64: value", "");
		case FILE_PATH:
			return from_file(arg, what, max_len, first_line);
		default:
			return from_agent(value, what, max_len, sa);
		}
	}

	if (strlen(value) > max_len) {
		err("the %s is longer than %zu bytes", what, max_len);
		return NULL;
	}

	return copy_n(value, strlen(value));
}

char *
password_ask(const char *prompt, const char *what)
{
	// Its buffer is reused by the next call.
	const char *typed = getpass(prompt);

	if (typed == NULL) {
		err("there is no terminal to type the %s on", what);
		return NULL;
	}

	char *copy = copy_n(typed, strlen(typed));

	// getpass() keeps it in a static buffer.
	wipe((char *)typed, strlen(typed));
	return copy;
}

bool
password_set_config(as_config *config, const char *user, const char *pw,
		as_config_tls *tls, const sa_config *sa)
{
	if (set_config(config, user, pw, tls, sa)) {
		return true;
	}

	// The user's password can be in it by the time the key's can't be had. It's
	// on main()'s stack, so nothing else wipes it.
	wipe(config->password, sizeof(config->password));
	return false;
}

void
password_wipe(char *buf, size_t size)
{
	wipe(buf, size);
}

void
password_wipe_client(aerospike *as)
{
	if (as->config.tls.keyfile_pw != NULL) {
		password_wipe(as->config.tls.keyfile_pw,
				strlen(as->config.tls.keyfile_pw));
	}

	password_wipe(as->config.password, sizeof(as->config.password));

	// A shallow copy of the config: its TLS key password is the one above.
	if (as->config_orig != NULL) {
		password_wipe(as->config_orig->password,
				sizeof(as->config_orig->password));
	}
}

void
password_free(char *pw)
{
	if (pw != NULL) {
		wipe_free(pw, strlen(pw) + 1);
	}
}
