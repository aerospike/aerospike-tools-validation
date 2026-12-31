// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

// Tests of the client config that --tls-name and --prefer-racks set up: the
// default TLS name goes on each host that doesn't give one, and the rack IDs
// are added in order, or refused. And of the user agent that the client sends.

#include <stdio.h>
#include <string.h>

#include <aerospike/as_config.h>
#include <aerospike/as_host.h>

#include <utils.h>

// The client's name and version in the user agent, defined in the C client.
extern char *aerospike_client_language;
extern char *aerospike_client_version;

static uint32_t g_checks;
static uint32_t g_failures;

static void
expect(bool ok, const char *what, const char *detail)
{
	g_checks++;

	if (! ok) {
		g_failures++;
		fprintf(stderr, "FAIL %s: %s\n", what, detail);
	}
}

static void
test_default_tls_name(void)
{
	as_config c;

	as_config_init(&c);
	as_config_add_hosts(&c, "a:3000,b:tls-b:3001,c", 3002);
	set_default_tls_name(&c, "dflt");

	static const char *want[] = { "dflt", "tls-b", "dflt" };

	expect(c.hosts->size == 3, "hosts", "not 3");

	for (uint32_t i = 0; i < c.hosts->size && i < 3; i++) {
		as_host *h = as_vector_get(c.hosts, i);

		expect(h->tls_name != NULL && strcmp(h->tls_name, want[i]) == 0,
				"TLS name", h->name);
	}

	as_config_destroy(&c);
}

static void
check_racks(const char *list, bool want_ok, const int *want, uint32_t n)
{
	as_config c;

	as_config_init(&c);

	bool ok = parse_rack_ids(list, &c) && parse_rack_ids(list, NULL);
	uint32_t got_n = c.rack_ids != NULL ? c.rack_ids->size : 0;

	expect(ok == want_ok, "rack list accepted or refused", list);

	if (want_ok) {
		bool same = got_n == n;

		for (uint32_t i = 0; same && i < n; i++) {
			same = *(int *)as_vector_get(c.rack_ids, i) == want[i];
		}

		expect(same, "rack IDs in order", list);
	}

	as_config_destroy(&c);
}

static void
test_rack_ids(void)
{
	check_racks("4", true, (const int[]){ 4 }, 1);
	check_racks("4,2, 7", true, (const int[]){ 4, 2, 7 }, 3);
	check_racks("0,2147483647", true, (const int[]){ 0, 2147483647 }, 2);
	check_racks("", false, NULL, 0);
	check_racks("1,x", false, NULL, 0);
	check_racks("-1", false, NULL, 0);
	check_racks("2147483648", false, NULL, 0);
	check_racks("1,,2", false, NULL, 0);
}

// What --tls-name and --prefer-racks set up, together and apart.
static void
test_client_options(void)
{
	as_config c;
	as_policy_scan p;

	as_config_init(&c);
	as_policy_scan_init(&p);
	as_config_add_hosts(&c, "a:3000,b:tls-b:3001", 3000);
	set_client_options(&c, &p, "dflt", "3,1");

	as_host *a = as_vector_get(c.hosts, 0);
	as_host *b = as_vector_get(c.hosts, 1);

	expect(a->tls_name != NULL && strcmp(a->tls_name, "dflt") == 0 &&
			b->tls_name != NULL && strcmp(b->tls_name, "tls-b") == 0,
			"client options", "TLS names");
	expect(c.rack_aware && c.rack_ids != NULL && c.rack_ids->size == 2 &&
			*(int *)as_vector_get(c.rack_ids, 0) == 3 &&
			*(int *)as_vector_get(c.rack_ids, 1) == 1, "client options",
			"rack IDs");
	expect(p.replica == AS_POLICY_REPLICA_PREFER_RACK, "client options",
			"scan prefers the racks");
	as_config_destroy(&c);

	as_config_init(&c);
	as_policy_scan_init(&p);
	as_config_add_hosts(&c, "a:3000", 3000);
	set_client_options(&c, &p, NULL, NULL);
	a = as_vector_get(c.hosts, 0);
	expect(a->tls_name == NULL && ! c.rack_aware && c.rack_ids == NULL &&
			p.replica != AS_POLICY_REPLICA_PREFER_RACK, "client options",
			"neither option changes nothing");
	as_config_destroy(&c);
}

// The user agent as the C client makes it, for a user, or none with "".
static void
check_user_agent(const char *version, const char *user, as_auth_mode mode,
		const char *want)
{
	as_config c;
	char got[256];

	as_config_init(&c);
	c.auth_mode = mode;
	snprintf(c.user, sizeof(c.user), "%s", user);
	set_user_agent(&c, version);
	snprintf(got, sizeof(got), "1,%s-%s,%s", aerospike_client_language,
			aerospike_client_version, c.app_id != NULL ? c.app_id : "NULL");
	expect(strcmp(got, want) == 0, "user agent", got);
	expect(strlen(got) <= 63, "user agent of at most 63 bytes", got);
	expect(strcmp(c.user, user) == 0, "user agent leaves the user", c.user);
	as_config_destroy(&c);
}

static void
test_user_agent(void)
{
	check_user_agent("3.0.0", "", AS_AUTH_INTERNAL,
			"1,asvalidation-3.0.0,unknown");
	check_user_agent("3.0.0-rc3", "alice", AS_AUTH_INTERNAL,
			"1,asvalidation-3.0.0,alice");
	check_user_agent("3.0.0-rc3-4-gabc1234", "alice", AS_AUTH_EXTERNAL,
			"1,asvalidation-3.0.0,alice");
	// The server takes the user from the certificate.
	check_user_agent("3.0.0", "alice", AS_AUTH_PKI,
			"1,asvalidation-3.0.0,unknown");

	// 42 bytes are left for the user.
	check_user_agent("3.0.0", "u23456789012345678901234567890123456789012",
			AS_AUTH_INTERNAL,
			"1,asvalidation-3.0.0,u23456789012345678901234567890123456789012");
	check_user_agent("3.0.0", "u234567890123456789012345678901234567890123",
			AS_AUTH_INTERNAL,
			"1,asvalidation-3.0.0,u23456789012345678901234567890123456789012");
	// A two-byte character that the cut would split is left out.
	check_user_agent("3.0.0", "u2345678901234567890123456789012345678901\xc3\xa9",
			AS_AUTH_INTERNAL,
			"1,asvalidation-3.0.0,u2345678901234567890123456789012345678901");
}

int
main(void)
{
	test_default_tls_name();
	test_rack_ids();
	test_client_options();
	test_user_agent();

	printf("test_hosts: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
