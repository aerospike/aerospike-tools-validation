// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>

#include <backup.h>
#include <report.h>


//==========================================================
// Public API.
//

// Checks one scanned record's list/map, type-16 and language blob (particle
// type 7 to 12) bins, counting the findings in bc and adding each to 'rr',
// then applies the fixes bc's options ask for: the vector and language blob
// fix first, then the list fixes, each of a list that holds nothing server
// 8.2.1 refuses as a vector and isn't nested too deep. Each fix's result goes
// in 'rr'.
// Returns true if the record has a finding, so it goes in the report.
// *deepest is raised to the deepest list/map level seen. 'rr' starts zeroed;
// the caller destroys it.
bool record_check(aerospike *as, as_record *rec, backup_config *bc,
		uint32_t *deepest, record_report *rr);
