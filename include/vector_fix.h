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

#include <backup.h>


//==========================================================
// Inlines & macros.
//

// Whether a bin is what server 8.2.1 reads as a vector: particle type 16. The
// scan reads it as bytes of that type, whatever the bytes hold.
static inline bool
vector_is_bin(const as_bytes *b)
{
	return as_bytes_get_type(b) == AS_BYTES_VECTOR;
}


//==========================================================
// Public API.
//

// Rewrites the bins of a record that server 8.2.1 refuses as vectors: a
// malformed type-16 bin as a blob with the same bytes, and a list/map holding
// vector bytes with their subtype changed from 16 to blob. Valid type-16 bins
// are left alone. Only those bins are written, with a generation check, so a
// record updated since it was read is not overwritten, and the record's TTL is
// kept. On success the record is changed to match what was written, so a list
// fix that rewrites the whole record afterwards carries the change. Adds to
// bc's vector fix counters. Returns true if the record no longer holds
// anything server 8.2.1 refuses as a vector.
bool vector_fix_record(aerospike *as, as_record *rec, backup_config *bc);
