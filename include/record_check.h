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
