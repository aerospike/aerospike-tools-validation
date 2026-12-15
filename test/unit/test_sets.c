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

// Tests of --set's list of sets: the names it accepts or refuses, the list the
// banner shows, the filter expression that a scan of more than one set runs
// with, and the server builds that support it.

#include <stdio.h>
#include <string.h>

#include <aerospike/as_exp.h>
#include <aerospike/as_vector.h>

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

// Parses list and wants it accepted with the n names in want, in order, or
// refused when want_ok is false.
static void
check_parse(const char *list, bool want_ok, const char *const *want, uint32_t n)
{
	as_vector sets;

	as_vector_init(&sets, AS_SET_MAX_SIZE, 4);

	bool ok = parse_set_list(list, &sets);

	expect(ok == want_ok, "set list accepted or refused", list);

	if (want_ok) {
		bool same = sets.size == n;

		for (uint32_t i = 0; same && i < n; i++) {
			same = strcmp(as_vector_get(&sets, i), want[i]) == 0;
		}

		expect(same, "set names in order", list);
	}

	as_vector_destroy(&sets);
}

static void
test_parse(void)
{
	char longest[AS_SET_MAX_SIZE];
	char too_long[AS_SET_MAX_SIZE + 1];
	char with_long[AS_SET_MAX_SIZE + 3];

	memset(longest, 'x', sizeof(longest) - 1);
	longest[sizeof(longest) - 1] = 0;
	memset(too_long, 'y', sizeof(too_long) - 1);
	too_long[sizeof(too_long) - 1] = 0;
	snprintf(with_long, sizeof(with_long), "a,%s", too_long);

	check_parse("", true, NULL, 0);
	check_parse("a", true, (const char *const[]){ "a" }, 1);
	check_parse("a,b,c", true, (const char *const[]){ "a", "b", "c" }, 3);
	check_parse(" b , a,b, a ", true, (const char *const[]){ "b", "a" }, 2);
	check_parse(longest, true, (const char *const[]){ longest }, 1);
	check_parse(too_long, false, NULL, 0);
	check_parse(with_long, false, NULL, 0);
	check_parse("a,,b", false, NULL, 0);
	check_parse("a,", false, NULL, 0);
	check_parse(",", false, NULL, 0);
	check_parse(" ", false, NULL, 0);
}

static void
check_format(const char *list, size_t size, const char *want)
{
	as_vector sets;
	char buf[128];

	as_vector_init(&sets, AS_SET_MAX_SIZE, 4);
	parse_set_list(list, &sets);
	memset(buf, '#', sizeof(buf));
	format_set_list(&sets, buf, size);
	expect(strcmp(buf, want) == 0, "formatted set list", list);
	as_vector_destroy(&sets);
}

static void
test_format(void)
{
	check_format("", 128, "[all]");
	check_format("a", 128, "a");
	check_format(" a , b,a", 128, "a,b");
	check_format("abc,def", 4, "abc");
	check_format("abc,def", 6, "abc,d");
	check_format("abc", 3, "ab");
}

// Compiles list's filter and wants the same bytes as want, or no filter when
// want is NULL.
static void
check_filter(const char *list, as_exp *want)
{
	as_vector sets;

	as_vector_init(&sets, AS_SET_MAX_SIZE, 4);
	parse_set_list(list, &sets);

	as_exp *got = set_filter_exp(&sets);

	if (want == NULL) {
		expect(got == NULL, "no filter", list);
	}
	else {
		expect(got != NULL && got->packed_sz == want->packed_sz &&
				memcmp(got->packed, want->packed, want->packed_sz) == 0,
				"filter expression", list);
	}

	as_exp_destroy(got);
	as_exp_destroy(want);
	as_vector_destroy(&sets);
}

static void
test_filter(void)
{
	check_filter("", NULL);

	as_exp_build(one, as_exp_cmp_eq(as_exp_set_name(), as_exp_str("a")));
	check_filter("a", one);

	as_exp_build(two, as_exp_or(
			as_exp_cmp_eq(as_exp_set_name(), as_exp_str("a")),
			as_exp_cmp_eq(as_exp_set_name(), as_exp_str("bb"))));
	check_filter("a,bb", two);

	as_exp_build(three, as_exp_or(
			as_exp_cmp_eq(as_exp_set_name(), as_exp_str("x")),
			as_exp_cmp_eq(as_exp_set_name(), as_exp_str("y")),
			as_exp_cmp_eq(as_exp_set_name(), as_exp_str("z"))));
	check_filter("x,y,x,z", three);
}

static void
check_build(const char *build, bool want)
{
	expect(build_at_least(build, 5, 2) == want, "build at least 5.2", build);
}

static void
test_build(void)
{
	check_build("5.2.0.0", true);
	check_build("5.2.0.7", true);
	check_build("5.10.0.1", true);
	check_build("6.0.0.0", true);
	check_build("8.2.1.0", true);
	check_build("10.0.0.0", true);
	check_build("5.1.0.42", false);
	check_build("4.9.0.37", false);
	check_build("4.10.0.0", false);
	check_build("3.15.1.4", false);
	check_build("5", false);
	check_build("5.", false);
	check_build("", false);
	check_build("E-5.2.0", false);
}

int
main(void)
{
	test_parse();
	test_format();
	test_filter();
	test_build();

	printf("test_sets: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
