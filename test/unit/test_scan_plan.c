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

// Tests of how a run divides its scan: the ranges cover every partition once,
// the --max-records shares add up to the cap, and the --records-per-second
// shares keep each node within it.

#include <stdbool.h>
#include <stdio.h>

#include <scan_plan.h>

static uint32_t g_checks;
static uint32_t g_failures;

static void
expect(bool ok, const char *what, uint64_t a, uint64_t b)
{
	g_checks++;

	if (! ok) {
		g_failures++;
		fprintf(stderr, "FAIL %s (%lu, %lu)\n", what, (unsigned long)a,
				(unsigned long)b);
	}
}

// Splits the range into every number of parts from 1 to its size, and checks
// they are consecutive, none empty, cover it, and differ in size by at most one.
static void
check_split(uint32_t first, uint32_t count)
{
	for (uint32_t n = 1; n <= count; n++) {
		uint32_t next = first;
		uint32_t min = SCAN_PLAN_N_PARTITIONS;
		uint32_t max = 0;
		bool ok = true;

		for (uint32_t i = 0; i < n; i++) {
			uint32_t begin;
			uint32_t part;

			scan_plan_range(first, count, n, i, &begin, &part);
			ok = ok && begin == next && part != 0;
			next = begin + part;
			min = part < min ? part : min;
			max = part > max ? part : max;
		}

		expect(ok && next == first + count && max - min <= 1, "ranges", first,
				n);
	}
}

static void
test_ranges(void)
{
	check_split(0, SCAN_PLAN_N_PARTITIONS);
	check_split(361, 10);
	check_split(4095, 1);
	check_split(1000, 3000);
}

// The shares add up to the cap, differ by at most one, and only a cap below
// the number of jobs leaves a job with none.
static void
test_quotas(void)
{
	static const uint64_t caps[] = { 1, 2, 7, 99, 100, 101, 1000, 4096,
			1000000007, (uint64_t)1 << 40 };
	static const uint32_t jobs[] = { 1, 2, 3, 10, 64, 100 };

	for (uint32_t c = 0; c < sizeof(caps) / sizeof(caps[0]); c++) {
		for (uint32_t j = 0; j < sizeof(jobs) / sizeof(jobs[0]); j++) {
			uint64_t sum = 0;
			uint64_t min = UINT64_MAX;
			uint64_t max = 0;
			uint32_t n_zero = 0;

			for (uint32_t i = 0; i < jobs[j]; i++) {
				uint64_t q = scan_plan_quota(caps[c], NULL, jobs[j], i);

				sum += q;
				min = q < min ? q : min;
				max = q > max ? q : max;
				n_zero += q == 0 ? 1 : 0;
			}

			expect(sum == caps[c] && max - min <= 1, "quota sum", caps[c],
					jobs[j]);
			expect(n_zero == (caps[c] < jobs[j] ? jobs[j] - caps[c] : 0),
					"jobs without a quota", caps[c], jobs[j]);
		}
	}
}

// Weighted by partition count, an uneven -X list gets shares that add up to
// the cap and follow the weights: -X 0-4095,4095 puts nearly all of the cap on
// the 4095-partition job.
static void
test_weighted_quotas(void)
{
	static const uint32_t w2[] = { 4095, 1 };
	static const uint32_t w4[] = { 1000, 1, 3095, 1 };
	static const uint32_t w1[] = { 7 };
	static const struct {
		const uint32_t *w;
		uint32_t n;
	} sets[] = { { w2, 2 }, { w4, 4 }, { w1, 1 } };
	static const uint64_t caps[] = { 1, 3, 100, 100000, 1000000007,
			UINT64_MAX / 2 };

	for (uint32_t s = 0; s < sizeof(sets) / sizeof(sets[0]); s++) {
		uint64_t total = 0;

		for (uint32_t i = 0; i < sets[s].n; i++) {
			total += sets[s].w[i];
		}

		for (uint32_t c = 0; c < sizeof(caps) / sizeof(caps[0]); c++) {
			uint64_t sum = 0;
			bool close = true;

			for (uint32_t i = 0; i < sets[s].n; i++) {
				uint64_t q = scan_plan_quota(caps[c], sets[s].w, sets[s].n, i);
				uint64_t ideal = (uint64_t)((unsigned __int128)caps[c] *
						sets[s].w[i] / total);

				sum += q;
				close = close && q >= ideal && q <= ideal + 1;
			}

			expect(sum == caps[c], "weighted quota sum", caps[c], sets[s].n);
			expect(close, "weighted quota follows the weights", caps[c],
					sets[s].n);
		}
	}

	// The case from the review: 100000 over 4095 and 1 partitions.
	expect(scan_plan_quota(100000, w2, 2, 0) == 99976 &&
			scan_plan_quota(100000, w2, 2, 1) == 24, "-X 0-4095,4095 shares",
			100000, 2);
}

// Each node serves at most n_threads scans at once, each at its share, so the
// shares add up to at most the limit, and none is 0, which is no limit.
static void
test_rps(void)
{
	static const uint32_t rates[] = { 1, 2, 5, 9, 10, 11, 100, 1000 };

	for (uint32_t r = 0; r < sizeof(rates) / sizeof(rates[0]); r++) {
		for (uint32_t t = 1; t <= 100; t++) {
			uint32_t n_threads = t;
			uint32_t share = scan_plan_rps(rates[r], &n_threads);

			expect(share != 0 && n_threads >= 1 && n_threads <= t &&
					(uint64_t)share * n_threads <= rates[r], "rps share",
					rates[r], t);
		}
	}

	uint32_t n_threads = 10;

	expect(scan_plan_rps(0, &n_threads) == 0 && n_threads == 10,
			"no rps limit", 0, n_threads);

	n_threads = 0;
	expect(scan_plan_rps(10, &n_threads) == 10 && n_threads == 0,
			"no threads", 10, n_threads);
}

int
main(void)
{
	test_ranges();
	test_quotas();
	test_weighted_quotas();
	test_rps();

	printf("test_scan_plan: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
