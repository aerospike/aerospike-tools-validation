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

#include <stddef.h>

#include <scan_plan.h>


//==========================================================
// Public API.
//

void
scan_plan_range(uint32_t first, uint32_t count, uint32_t n, uint32_t i,
		uint32_t *part_begin, uint32_t *part_count)
{
	uint32_t start = i * count / n;
	uint32_t end = (i + 1) * count / n;

	*part_begin = first + start;
	*part_count = end - start;
}

static uint64_t
weighted_share(uint64_t max_records, uint32_t weight, uint64_t total)
{
	return (uint64_t)((unsigned __int128)max_records * weight / total);
}

uint64_t
scan_plan_quota(uint64_t max_records, const uint32_t *weights,
		uint32_t n_jobs, uint32_t i)
{
	if (weights == NULL) {
		return max_records / n_jobs + (i < max_records % n_jobs ? 1 : 0);
	}

	uint64_t total = 0;

	for (uint32_t j = 0; j < n_jobs; j++) {
		total += weights[j];
	}

	uint64_t given = 0;

	for (uint32_t j = 0; j < n_jobs; j++) {
		given += weighted_share(max_records, weights[j], total);
	}

	// The shares round down, and leave less than n_jobs over.
	return weighted_share(max_records, weights[i], total) +
			(i < max_records - given ? 1 : 0);
}

uint32_t
scan_plan_rps(uint32_t rps, uint32_t *n_threads)
{
	if (rps == 0) {
		return 0;
	}

	if (*n_threads == 0) {
		return rps;
	}

	if (*n_threads > rps) {
		*n_threads = rps;
	}

	return rps / *n_threads;
}
