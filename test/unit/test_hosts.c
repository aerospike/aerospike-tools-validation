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

// Tests of the client config that --tls-name and --prefer-racks set up: the
// default TLS name goes on each host that doesn't give one, and the rack IDs
// are added in order, or refused.

#include <stdio.h>
#include <string.h>

#include <aerospike/as_config.h>
#include <aerospike/as_host.h>

#include <utils.h>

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

int
main(void)
{
	test_default_tls_name();
	test_rack_ids();
	test_client_options();

	printf("test_hosts: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
