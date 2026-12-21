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

// Tests of password_find() and the Secret Agent's settings. The Secret Agent is
// a thread that answers one request with given bytes, so it can also answer as
// no real agent would. Each case checks what's logged, which must never hold
// the password.

#include <arpa/inet.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_b64.h>

#include <aerospike/aerospike.h>
#include <password.h>

//==========================================================
// Typedefs & constants.
//

#define AGENT_MAGIC 0x51dec1cc
#define MAX_LEN 63
#define SECRET "xyzzy-PASS"

typedef enum {
	AGENT_ANSWERS,
	AGENT_CLOSES, // at once, before it reads the request
	AGENT_HANGS
} agent_mode;

typedef struct agent_s {
	int listener;
	agent_mode mode;
	const void *answer;
	size_t answer_sz;
	char request[1024]; // as received, after the header
	bool pipe_ignored; // SIGPIPE was ignored while the request came in
	pthread_t thread;
} agent;

static uint32_t g_checks;
static uint32_t g_failures;
static char g_log[8192]; // what the last call logged
static char g_dir[] = "/tmp/test_password.XXXXXX";


//==========================================================
// Helpers.
//

static void
expect(bool ok, const char *name, const char *what)
{
	g_checks++;

	if (! ok) {
		g_failures++;
		fprintf(stdout, "FAIL %s: %s\n%s", name, what, g_log);
	}
}

// password_find() with standard error kept in g_log.
static char *
find(const char *value, size_t max_len, bool first_line, const sa_config *sa)
{
	char path[64];

	snprintf(path, sizeof(path), "%s/log", g_dir);
	fflush(stderr);

	int saved = dup(STDERR_FILENO);
	int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);

	dup2(fd, STDERR_FILENO);

	char *pw = password_find(value, "password", max_len, first_line, sa);

	fflush(stderr);
	dup2(saved, STDERR_FILENO);
	close(saved);

	ssize_t n = pread(fd, g_log, sizeof(g_log) - 1, 0);

	g_log[n < 0 ? 0 : n] = 0;
	close(fd);
	return pw;
}

static void
check_is(const char *name, const char *value, bool first_line,
		const sa_config *sa, const char *want)
{
	char *pw = find(value, MAX_LEN, first_line, sa);

	expect(pw != NULL && strcmp(pw, want) == 0, name, "wrong password");
	expect(g_log[0] == 0, name, "logged something");
	cf_free(pw);
}

// The log holds 'says', and not the password or its base64.
static void
check_fails(const char *name, const char *value, const sa_config *sa,
		const char *says)
{
	char *pw = find(value, MAX_LEN, false, sa);

	expect(pw == NULL, name, "found a password");
	expect(strstr(g_log, says) != NULL, name, says);
	expect(strstr(g_log, "xyzzy") == NULL && strstr(g_log, "eHl6enk") == NULL,
			name, "logged the password");
	cf_free(pw);
}

static const char *
file_value(const char *contents, size_t sz)
{
	static char value[80];
	char path[64];

	snprintf(path, sizeof(path), "%s/pw", g_dir);
	snprintf(value, sizeof(value), "file:%s", path);

	FILE *f = fopen(path, "w");

	fwrite(contents, 1, sz, f);
	fclose(f);
	return value;
}

static void *
agent_run(void *arg)
{
	agent *a = arg;
	int fd = accept(a->listener, NULL, NULL);

	if (a->mode == AGENT_CLOSES) {
		// Discards what was sent and resets the connection.
		struct linger now = { 1, 0 };

		setsockopt(fd, SOL_SOCKET, SO_LINGER, &now, sizeof(now));
		close(fd);
		return NULL;
	}

	uint32_t head[2];

	if (recv(fd, head, sizeof(head), MSG_WAITALL) == sizeof(head)) {
		size_t sz = ntohl(head[1]);

		if (ntohl(head[0]) == AGENT_MAGIC && sz < sizeof(a->request)) {
			recv(fd, a->request, sz, MSG_WAITALL);
		}
	}

	// The client is still in its request, waiting for the answer.
	struct sigaction now;

	sigaction(SIGPIPE, NULL, &now);
	a->pipe_ignored = now.sa_handler == SIG_IGN;

	if (a->mode == AGENT_ANSWERS) {
		send(fd, a->answer, a->answer_sz, 0);
	}

	// Until the client closes it.
	char c;

	while (recv(fd, &c, 1, 0) > 0) {
	}

	close(fd);
	return NULL;
}

static void
agent_start(agent *a, sa_config *sa, agent_mode mode, const void *answer,
		size_t answer_sz)
{
	struct sockaddr_in addr = { .sin_family = AF_INET,
			.sin_addr.s_addr = htonl(INADDR_LOOPBACK) };
	socklen_t len = sizeof(addr);
	char port[8];

	memset(a, 0, sizeof(*a));
	a->mode = mode;
	a->answer = answer;
	a->answer_sz = answer_sz;
	a->listener = socket(AF_INET, SOCK_STREAM, 0);
	bind(a->listener, (struct sockaddr *)&addr, sizeof(addr));
	listen(a->listener, 1);
	getsockname(a->listener, (struct sockaddr *)&addr, &len);
	snprintf(port, sizeof(port), "%u", ntohs(addr.sin_port));
	sa_config_init(sa);
	sa_config_set_address(sa, NULL, port);
	sa_config_set_timeout(sa, mode == AGENT_HANGS ? "200" : "5000");
	pthread_create(&a->thread, NULL, agent_run, a);
}

static void
agent_stop(agent *a, sa_config *sa)
{
	pthread_join(a->thread, NULL);
	close(a->listener);
	sa_config_destroy(sa);
}

// An answer with the header a real agent sends. The caller frees it.
static uint8_t *
answer(const char *json, size_t *sz)
{
	uint32_t head[2] = { htonl(AGENT_MAGIC), htonl((uint32_t)strlen(json)) };
	uint8_t *buf = malloc(sizeof(head) + strlen(json));

	memcpy(buf, head, sizeof(head));
	memcpy(buf + sizeof(head), json, strlen(json));
	*sz = sizeof(head) + strlen(json);
	return buf;
}

// An answer that gives the secret.
static uint8_t *
secret_answer(const void *secret, size_t secret_sz, size_t *sz)
{
	char b64[1024];
	char json[1100];

	cf_b64_encode(secret, (uint32_t)secret_sz, b64);
	b64[cf_b64_encoded_len((uint32_t)secret_sz)] = 0;
	snprintf(json, sizeof(json), "{\"SecretValue\":\"%s\"}", b64);
	return answer(json, sz);
}


//==========================================================
// Tests.
//

static void
test_literal(void)
{
	char longest[MAX_LEN + 2];

	memset(longest, 'p', sizeof(longest));
	longest[MAX_LEN] = 0;
	check_is("literal", SECRET, false, NULL, SECRET);
	check_is("empty literal", "", false, NULL, "");
	check_is("upper-case prefix", "ENV:HOME", false, NULL, "ENV:HOME");
	check_is("no colon", "secrets", false, NULL, "secrets");
	check_is("longest", longest, false, NULL, longest);
	longest[MAX_LEN] = 'p';
	longest[MAX_LEN + 1] = 0;
	check_fails("too long", longest, NULL, "longer than 63 bytes");
	expect(strstr(g_log, "ppp") == NULL, "too long", "logged the password");
}

static void
test_env(void)
{
	setenv("TP_PW", SECRET, 1);
	setenv("TP_FORM", "env:TP_PW", 1);
	setenv("TP_EMPTY", "", 1);
	setenv("TP_B64", "eHl6enktUEFTUw==", 1);
	setenv("TP_WRAPPED", "eHl6\r\nenktUEFT\nUw==\n", 1);
	setenv("TP_LINE_END", "eHl6enktUEFTUwo=", 1); // SECRET and a line feed
	setenv("TP_BAD", "eHl6enk!", 1);
	setenv("TP_FORM_B64", "YjY0OlhY", 1); // b64:XX
	unsetenv("TP_NONE");

	check_is("env", "env:TP_PW", false, NULL, SECRET);
	check_is("env holding a form", "env:TP_FORM", false, NULL, "env:TP_PW");
	check_fails("env not set", "env:TP_NONE", NULL,
			"missing password environment variable TP_NONE");
	check_fails("env empty", "env:TP_EMPTY", NULL,
			"empty password environment variable TP_EMPTY");
	check_fails("env without a name", "env:", NULL, "env: needs a variable name");

	check_is("env-b64", "env-b64:TP_B64", false, NULL, SECRET);
	check_is("env-b64 in lines", "env-b64:TP_WRAPPED", false, NULL, SECRET);
	check_is("env-b64 with a line end", "env-b64:TP_LINE_END", false, NULL, SECRET);
	check_is("env-b64 holding a form", "env-b64:TP_FORM_B64", false, NULL, "b64:XX");
	check_fails("env-b64 not set", "env-b64:TP_NONE", NULL,
			"missing password environment variable TP_NONE");
	check_fails("env-b64 bad", "env-b64:TP_BAD", NULL,
			"from environment variable TP_BAD isn't valid base64");

	check_is("b64", "b64:eHl6enktUEFTUw==", false, NULL, SECRET);
	check_is("b64 of a prefix", "b64:ZW52OlhY", false, NULL, "env:XX");
	check_fails("b64 cut short", "b64:eHl6enk", NULL,
			"from the b64: value isn't valid base64");
	check_fails("b64 of a NUL", "b64:eHl6enkAYQ==", NULL, "NUL byte");
	check_fails("b64 of a line feed", "b64:Cg==", NULL, "is empty");
	check_fails("b64 of nothing", "b64:", NULL, "b64: needs a base64 value");

	// Far too long to be a password. A config file could hold 1.5 GB of it,
	// which overflowed the decoder's size.
	char *huge = malloc(100004);

	memcpy(huge, "b64:", 4);
	memset(huge + 4, 'A', 100000);
	huge[100003] = 0;
	check_fails("b64 too long", huge, NULL, "from the b64: value is longer than 63 bytes");
	free(huge);

	// The longest passwords, with the line end echo adds, encoded the way
	// base64 tools wrap them: 76 columns, CRLF, and a line end after the last.
	static const size_t longest[] = { MAX_LEN, TLS_KEY_PASSWORD_MAX };

	for (int i = 0; i < 2; i++) {
		size_t len = longest[i];
		char *raw = malloc(len + 1);
		char *enc = malloc(cf_b64_encoded_len((uint32_t)len + 1) + 1);
		char *value = malloc(4 + 2 * cf_b64_encoded_len((uint32_t)len + 1) + 3);
		char name[48];

		memset(raw, 'p', len);
		raw[len] = '\n';
		cf_b64_encode((const uint8_t *)raw, (uint32_t)len + 1, enc);

		size_t enc_len = cf_b64_encoded_len((uint32_t)len + 1);
		size_t off = 4;

		memcpy(value, "b64:", 4);

		for (size_t at = 0; at < enc_len; at += 76) {
			size_t n = enc_len - at < 76 ? enc_len - at : 76;

			memcpy(value + off, enc + at, n);
			off += n;
			memcpy(value + off, "\r\n", 2);
			off += 2;
		}

		value[off] = 0;
		snprintf(name, sizeof(name), "b64 of %zu bytes, wrapped", len);

		char *pw = find(value, len, false, NULL);

		expect(pw != NULL && strlen(pw) == len && memcmp(pw, raw, len) == 0,
				name, "not the password");
		password_free(pw);
		free(raw);
		free(enc);
		free(value);
	}
}

static void
test_file(void)
{
	char big[200];

	memset(big, 'x', sizeof(big));
	check_is("file", file_value(SECRET, strlen(SECRET)), false, NULL, SECRET);
	check_is("file, LF", file_value(SECRET "\n", 11), false, NULL, SECRET);
	check_is("file, CRLF", file_value(SECRET "\r\n", 12), false, NULL, SECRET);
	check_is("file, two LF", file_value("a\n\n", 3), false, NULL, "a\n");
	check_is("file, two lines", file_value("a\nb\n", 4), false, NULL, "a\nb");
	check_is("file, first line", file_value("a\r\nb\n", 5), true, NULL, "a");
	check_is("file, first line alone", file_value("a b", 3), true, NULL, "a b");

	char *pw = find(file_value("xyzzy\0a\n", 8), MAX_LEN, true, NULL);

	expect(pw == NULL && strstr(g_log, "NUL byte") != NULL, "file, NUL in the first line",
			"accepted");
	cf_free(pw);
	pw = find(file_value("\nxyzzy\n", 7), MAX_LEN, true, NULL);
	expect(pw == NULL && strstr(g_log, "is empty") != NULL, "file, empty first line",
			"accepted");
	cf_free(pw);
	check_is("file holding a form", file_value("env:HOME\n", 9), false, NULL,
			"env:HOME");
	check_is("file, longest", file_value("ppppppppppppppppppppppppppppppppppp"
			"pppppppppppppppppppppppppppp\r\n", 65), false, NULL,
			"ppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp");
	check_fails("file, empty", file_value("", 0), NULL, "is empty");
	check_fails("file, a line feed", file_value("\n", 1), NULL, "is empty");
	check_fails("file, NUL", file_value("xyzzy\0a", 7), NULL, "NUL byte");
	check_fails("file, too long", file_value(big, sizeof(big)), NULL,
			"longer than 63 bytes");
	check_fails("endless file", "file:/dev/zero", NULL, "NUL byte");
	check_fails("no file", "file:/none/such", NULL,
			"error while opening password file /none/such");
	check_fails("a folder", "file:/tmp", NULL, "error while");
	check_fails("file without a path", "file:", NULL, "file: needs a path");
}

static void
agent_case(const char *name, const char *value, agent_mode mode, uint8_t *buf,
		size_t sz, const char *want, const char *says)
{
	agent a;
	sa_config sa;

	agent_start(&a, &sa, mode, buf, sz);

	if (want != NULL) {
		check_is(name, value, false, &sa, want);
	}
	else {
		check_fails(name, value, &sa, says);
		expect(strstr(g_log, value) != NULL, name, "didn't name the secret");
	}

	agent_stop(&a, &sa);
	free(buf);
}

// A SIGPIPE handler other than SIG_IGN, so the test needn't depend on the one
// it inherits: a CI runner can start it with SIGPIPE ignored.
static void
on_pipe(int sig)
{
	(void)sig;
}

static void
test_agent(void)
{
	agent a;
	sa_config sa;
	size_t sz;
	uint8_t *buf = secret_answer(SECRET, strlen(SECRET), &sz);

	struct sigaction mine = { .sa_handler = on_pipe };
	struct sigaction inherited;

	sigemptyset(&mine.sa_mask);
	sigaction(SIGPIPE, &mine, &inherited);
	agent_start(&a, &sa, AGENT_ANSWERS, buf, sz);
	check_is("secret", "secrets:res:key", false, &sa, SECRET);
	agent_stop(&a, &sa);
	expect(strstr(a.request, "\"Resource\":\"res\"") != NULL &&
			strstr(a.request, "\"SecretKey\":\"key\"") != NULL, "secret",
			"wrong request");

	// A write to an agent that hung up raises SIGPIPE, so it's ignored during
	// the request, and restored after.
	struct sigaction now;

	sigaction(SIGPIPE, &inherited, &now);
	expect(a.pipe_ignored, "secret", "SIGPIPE wasn't ignored during the request");
	expect(now.sa_handler == on_pipe, "secret", "SIGPIPE wasn't restored");
	agent_start(&a, &sa, AGENT_ANSWERS, buf, sz);
	check_is("secret, no resource", "secrets:key", false, &sa, SECRET);
	agent_stop(&a, &sa);
	expect(strstr(a.request, "Resource") == NULL, "secret, no resource",
			"asked for a resource");
	free(buf);

	buf = secret_answer("env:HOME", 8, &sz);
	agent_case("secret holding a form", "secrets:r:k", AGENT_ANSWERS, buf, sz,
			"env:HOME", NULL);
	buf = secret_answer("a\n", 2, &sz);
	agent_case("secret with a line feed", "secrets:r:k", AGENT_ANSWERS, buf, sz,
			"a\n", NULL);
	buf = secret_answer("xyzzy\0a", 7, &sz);
	agent_case("secret with a NUL", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"NUL byte");

	char big[100];

	memset(big, 'p', sizeof(big));
	buf = secret_answer(big, sizeof(big), &sz);
	agent_case("secret too long", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"longer than 63 bytes");
	buf = answer("{\"SecretValue\":\"\"}", &sz);
	agent_case("empty secret", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"empty secret");
	buf = answer("{\"Error\":\"no \\u001b[31msuch\\nsecret\"}", &sz);
	agent_case("the agent's error", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"Secret Agent: response: no ?[31msuch?secret");
	buf = answer("{\"SecretValue\":\"xyzzy", &sz);
	agent_case("not JSON", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"failed to parse response");
	buf = answer("{\"SecretValue\":\"xyzzy!!!\"}", &sz);
	agent_case("not base64", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"failed to base64-decode");
	buf = answer("{\"Other\":\"xyzzy\"}", &sz);
	agent_case("no secret", "secrets:r:k", AGENT_ANSWERS, buf, sz, NULL,
			"failed to find");

	buf = malloc(8);
	memset(buf, 0xff, 8);
	agent_case("not an agent", "secrets:r:k", AGENT_ANSWERS, buf, 8, NULL,
			"bad magic");
	buf = malloc(8);
	memcpy(buf, (const uint32_t[]){ htonl(AGENT_MAGIC), 0xffffffff }, 8);
	agent_case("a 4 GiB answer", "secrets:r:k", AGENT_ANSWERS, buf, 8, NULL,
			"response too big");

	agent_case("agent hangs up", "secrets:r:k", AGENT_CLOSES, NULL, 0, NULL,
			"could not get the password");

	struct timespec t0;
	struct timespec t1;

	clock_gettime(CLOCK_MONOTONIC, &t0);
	agent_case("agent hangs", "secrets:r:k", AGENT_HANGS, NULL, 0, NULL,
			"timed out");
	clock_gettime(CLOCK_MONOTONIC, &t1);
	// The agent client's own default timeout is 1000 ms.
	expect((t1.tv_sec - t0.tv_sec) * 1000 + (t1.tv_nsec - t0.tv_nsec) / 1000000 < 900,
			"agent hangs", "--sa-timeout didn't apply");

	// Nothing listens on a port just closed.
	agent_start(&a, &sa, AGENT_CLOSES, NULL, 0);
	check_fails("a hang-up", "secrets:r:k", &sa, "could not get");
	pthread_join(a.thread, NULL);
	close(a.listener);
	check_fails("no agent", "secrets:r:k", &sa,
			"could not get the password secrets:r:k from the Secret Agent at 127.0.0.1 port ");
	expect(sa_config_set_ca_file(&sa, "/none/ca.pem"), "CA file", "refused");
	check_fails("no CA file", "secrets:r:k", &sa,
			"error while opening Secret Agent CA file /none/ca.pem");

	// A bigger CA file would lose its later certificates. One of exactly
	// 1 MiB is read, and fails as a CA, not for its size.
	char ca[64];
	char *ca_data = calloc(1, 1024 * 1024 + 1);

	snprintf(ca, sizeof(ca), "%s/ca.pem", g_dir);
	memset(ca_data, 'x', 1024 * 1024);

	FILE *f = fopen(ca, "w");

	fwrite(ca_data, 1, 1024 * 1024 + 1, f);
	fclose(f);
	sa_config_set_ca_file(&sa, ca);
	check_fails("CA file too big", "secrets:r:k", &sa, "is larger than 1048576 bytes");
	f = fopen(ca, "w");
	fwrite(ca_data, 1, 1024 * 1024, f);
	fclose(f);
	free(ca_data);
	check_fails("CA file of 1 MiB", "secrets:r:k", &sa, "could not get the password");
	expect(strstr(g_log, "is larger than") == NULL, "CA file of 1 MiB",
			"refused for its size");
	unlink(ca);

	// A config file that was skipped could have set the agent, so it isn't
	// asked.
	sa_config_note_skipped(&sa, "/etc/conf.d/a.conf");
	sa_config_note_skipped(&sa, "/etc/conf.d/b.conf");
	check_fails("a config file skipped", "secrets:r:k", &sa,
			"not asking the Secret Agent for the password secrets:r:k, because "
			"config file /etc/conf.d/a.conf was skipped");
	sa_config_destroy(&sa);

	check_fails("secret without a name", "secrets:", NULL,
			"secrets: needs a secret's name");
}

static void
test_settings(void)
{
	static const struct {
		const char *address;
		const char *port;
		const char *host; // NULL: refused
		const char *want_port; // or the option refused
	} cases[] = {
		{ NULL, NULL, "127.0.0.1", "3005" },
		{ "agent", NULL, "agent", "3005" },
		{ "agent:4000", NULL, "agent", "4000" },
		{ "agent:4000", "5000", "agent", "5000" },
		{ NULL, "05000", "127.0.0.1", "5000" },
		{ "::1", NULL, "::1", "3005" },
		{ "[::1]", NULL, "::1", "3005" },
		{ "[::1]:4000", NULL, "::1", "4000" },
		{ "[fe80::1%lo0]:4000", NULL, "fe80::1%lo0", "4000" },
		{ "", NULL, NULL, "sa-address" },
		{ ":4000", NULL, NULL, "sa-address" },
		{ "agent:", NULL, NULL, "sa-address" },
		{ "agent:0", NULL, NULL, "sa-address" },
		{ "agent:65536", NULL, NULL, "sa-address" },
		{ "agent:4000x", NULL, NULL, "sa-address" },
		{ "a:b:c", NULL, NULL, "sa-address" },
		{ "[::1", NULL, NULL, "sa-address" },
		{ "[::1]4000", NULL, NULL, "sa-address" },
		{ "[agent]:4000", NULL, NULL, "sa-address" },
		{ "[fe80::1%]", NULL, NULL, "sa-address" },
		{ "agent", "0", NULL, "sa-port" },
		{ "agent", "-1", NULL, "sa-port" },
		{ "agent", "65536", NULL, "sa-port" },
		{ "agent", "", NULL, "sa-port" }
	};

	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		sa_config sa;
		char name[64];

		snprintf(name, sizeof(name), "address %s, port %s",
				cases[i].address ? cases[i].address : "-",
				cases[i].port ? cases[i].port : "-");
		sa_config_init(&sa);

		const char *bad = sa_config_set_address(&sa, cases[i].address,
				cases[i].port);

		if (cases[i].host != NULL) {
			expect(bad == NULL && strcmp(sa.host, cases[i].host) == 0 &&
					strcmp(sa.port, cases[i].want_port) == 0, name, "wrong");
		}
		else {
			expect(bad != NULL && strcmp(bad, cases[i].want_port) == 0, name,
					"accepted");
			expect(strcmp(sa.host, SA_DEFAULT_HOST) == 0 &&
					strcmp(sa.port, SA_DEFAULT_PORT) == 0, name, "changed it");
		}

		sa_config_destroy(&sa);
	}

	static const char *const bad_timeouts[] = {
		"0", "-1", "", "1s", "2147483648", "99999999999999999999"
	};
	sa_config sa;

	sa_config_init(&sa);
	expect(sa_config_set_timeout(&sa, "2147483647") &&
			sa.timeout_ms == 2147483647, "timeout", "refused the largest");

	for (size_t i = 0; i < sizeof(bad_timeouts) / sizeof(bad_timeouts[0]); i++) {
		expect(! sa_config_set_timeout(&sa, bad_timeouts[i]) &&
				sa.timeout_ms == 2147483647, "timeout", bad_timeouts[i]);
	}

	expect(! sa_config_set_ca_file(&sa, "") && sa.ca_file == NULL, "CA file",
			"accepted an empty path");
	sa_config_destroy(&sa);
}


// Every copy of a password a client holds is wiped: aerospike_destroy() frees
// them as they are.
static void
test_wipe_client(void)
{
	static const char marker[] = "Wipe-Me-7f3a91c2";
	aerospike as;

	memset(&as, 0, sizeof(as));
	strcpy(as.config.password, marker);
	as.config.tls.keyfile_pw = strdup(marker);
	as.config_orig = calloc(1, sizeof(as_config));
	*as.config_orig = as.config;

	password_wipe_client(&as);

	char zeros[AS_PASSWORD_SIZE] = { 0 };

	expect(memcmp(as.config.password, zeros, sizeof(zeros)) == 0,
			"wipe client", "the config's password is left");
	expect(memchr(as.config.tls.keyfile_pw, 'W', sizeof(marker)) == NULL,
			"wipe client", "the TLS key password is left");
	expect(memcmp(as.config_orig->password, zeros, sizeof(zeros)) == 0,
			"wipe client", "config_orig's password is left");

	free(as.config.tls.keyfile_pw);
	free(as.config_orig);

	// Without config_orig or a TLS key password.
	memset(&as, 0, sizeof(as));
	strcpy(as.config.password, marker);
	password_wipe_client(&as);
	expect(memcmp(as.config.password, zeros, sizeof(zeros)) == 0,
			"wipe client", "the password is left without the others");
}

// password_set_config() for user "u" with password SECRET and a TLS key file,
// run in a child with no terminal and an empty standard input, so a prompt gets
// an empty answer, and with an alarm, so a read that never ends fails.
//
// Wants 'ok' back, 'log' in standard error, and the user's password in the
// config if it's ok, and nowhere in it if not.
static void
check_set_config(const char *name, const char *key_path, const char *key_pw,
		bool ok, const char *log)
{
	char path[64];

	snprintf(path, sizeof(path), "%s/log", g_dir);

	int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);

	fflush(stdout);
	fflush(stderr);

	pid_t pid = fork();

	if (pid == 0) {
		int null = open("/dev/null", O_RDONLY);

		setsid();
		alarm(20);
		dup2(null, STDIN_FILENO);
		dup2(fd, STDERR_FILENO);

		static as_config config;
		as_config_tls tls = { .keyfile = (char *)key_path,
				.keyfile_pw = strdup(key_pw) };
		sa_config sa;

		as_config_init(&config);
		sa_config_init(&sa);

		bool set = password_set_config(&config, "u", SECRET, &tls, &sa);
		char zeros[AS_PASSWORD_SIZE] = { 0 };
		bool left = strcmp(config.password, SECRET) == 0;
		bool wiped = memcmp(config.password, zeros, sizeof(zeros)) == 0;

		fflush(stderr);
		_exit(set != ok ? 1 : ok && ! left ? 2 : ! ok && ! wiped ? 3 :
				ok && tls.keyfile_pw != NULL ? 4 : 0);
	}

	int status = 0;

	waitpid(pid, &status, 0);

	ssize_t n = pread(fd, g_log, sizeof(g_log) - 1, 0);

	g_log[n < 0 ? 0 : n] = 0;
	close(fd);

	expect(WIFEXITED(status), name, "it never ended, or crashed");

	int rc = WIFEXITED(status) ? WEXITSTATUS(status) : 0;

	expect(rc != 1, name, ok ? "refused" : "accepted");
	expect(rc != 2, name, "the user's password isn't in the config");
	expect(rc != 3, name, "the user's password is left in the config");
	expect(rc != 4, name, "the TLS key password isn't NULL");
	expect(strstr(g_log, log) != NULL, name, log);
}

static void
test_set_config(void)
{
	char plain[64], enc[64], fifo[64], none[64], want[160];

	snprintf(plain, sizeof(plain), "%s/plain.pem", g_dir);
	snprintf(enc, sizeof(enc), "%s/enc.pem", g_dir);
	snprintf(fifo, sizeof(fifo), "%s/fifo.pem", g_dir);
	snprintf(none, sizeof(none), "%s/none.pem", g_dir);

	FILE *f = fopen(plain, "w");

	fputs("-----BEGIN PRIVATE KEY-----\nAAAA\n", f);
	fclose(f);
	f = fopen(enc, "w");
	fputs("-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n", f);
	fclose(f);
	mkfifo(fifo, 0600);

	// The control: the user's password does get into the config.
	check_set_config("plain key, no password", plain, DEFAULTPASSWORD, true, "");

	// Each way the TLS key password can fail, after that.
	unsetenv("ASVAL_NO_SUCH");
	check_set_config("TLS key password not found", plain, "env:ASVAL_NO_SUCH",
			false, "missing TLS key password environment variable");
	check_set_config("encrypted key, no password", enc, DEFAULTPASSWORD, false,
			"No TLS key password was typed");
	snprintf(want, sizeof(want), "Can't open the TLS key file %s: No such file",
			none);
	check_set_config("missing key, no password", none, DEFAULTPASSWORD, false,
			want);

	// Neither an endless device nor a FIFO with no writer is read.
	check_set_config("/dev/zero key, no password", "/dev/zero", DEFAULTPASSWORD,
			false, "the TLS key file /dev/zero isn't a regular file");
	check_set_config("FIFO key, no password", fifo, DEFAULTPASSWORD, false,
			"isn't a regular file");
	check_set_config("directory key, no password", g_dir, DEFAULTPASSWORD, false,
			"isn't a regular file");

	if (geteuid() != 0) {
		chmod(plain, 0);
		snprintf(want, sizeof(want), "Can't open the TLS key file %s: "
				"Permission denied", plain);
		check_set_config("unreadable key, no password", plain, DEFAULTPASSWORD,
				false, want);
	}

	unlink(plain);
	unlink(enc);
	unlink(fifo);
}


//==========================================================
// Main.
//

int
main(void)
{
	if (mkdtemp(g_dir) == NULL) {
		perror("mkdtemp");
		return 1;
	}

	test_literal();
	test_env();
	test_file();
	test_agent();
	test_settings();
	test_wipe_client();
	test_set_config();

	char path[64];

	snprintf(path, sizeof(path), "%s/log", g_dir);
	unlink(path);
	snprintf(path, sizeof(path), "%s/pw", g_dir);
	unlink(path);
	rmdir(g_dir);

	printf("test_password: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
