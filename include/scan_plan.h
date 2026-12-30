// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

// How a run divides its scan into jobs: the partition ranges of the default
// scan, each job's share of --max-records, and each job's share of
// --records-per-second.

#pragma once

//==========================================================
// Includes.
//

#include <stdint.h>


//==========================================================
// Typedefs & constants.
//

// A namespace's partitions.
#define N_PARTITIONS 4096


//==========================================================
// Public API.
//

// Part i of the n near-equal parts that split the range of 'count' partitions
// from 'first', n from 1 to count.
void scan_plan_range(uint32_t first, uint32_t count, uint32_t n, uint32_t i,
		uint32_t *part_begin, uint32_t *part_count);

// Job i's share of max_records, in proportion to weights[i], the job's
// partition count, or split evenly with weights NULL. The remainder goes one
// each to the first jobs. A share of 0 means the job reads nothing. Call it
// only with a cap: without one, each job's max_records is 0, which the client
// reads as no cap.
uint64_t scan_plan_quota(uint64_t max_records, const uint32_t *weights,
		uint32_t n_jobs, uint32_t i);

// Each partition scan job reads from every node at once, so a node serves up
// to *n_threads scans at a time. Lowers *n_threads to at most rps, and returns
// each scan's share of rps, so no node returns more than rps records per
// second. With rps 0, there is no limit, and it returns 0. With *n_threads 0,
// it returns rps.
uint32_t scan_plan_rps(uint32_t rps, uint32_t *n_threads);
