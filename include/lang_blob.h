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

// Language-specific blobs: bytes an old client serialized with its language's
// serializer, stored with particle type 7 (Java), 8 (C#), 9 (Python), 10
// (Ruby), 11 (PHP) or 12 (Erlang), as a bin or inside a list or map. Current
// clients read them as raw bytes, and --language-blob-fix rewrites them as
// regular blobs (type 4) with the same bytes.

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stdint.h>


//==========================================================
// Typedefs & constants.
//

#define LANG_BLOB_FIRST_TYPE 7
#define LANG_BLOB_LAST_TYPE 12

typedef enum {
	LANG_JAVA,
	LANG_CSHARP,
	LANG_PYTHON,
	LANG_RUBY,
	LANG_PHP,
	LANG_ERLANG,

	N_LANGS
} lang_blob;

typedef struct lang_stats_s {
	uint64_t bins; // bins of particle type 7 to 12
	uint64_t results[N_LANGS]; // those bins by language
	uint64_t fixed; // rewritten as blobs
	uint64_t fix_failed;
	uint64_t cdt_bins; // list/map bins holding language blobs
	uint64_t cdt_fixed;
	uint64_t cdt_fix_failed;
} lang_stats;


//==========================================================
// Inlines & macros.
//

static inline bool
is_lang_blob_type(uint32_t type)
{
	return type >= LANG_BLOB_FIRST_TYPE && type <= LANG_BLOB_LAST_TYPE;
}

// The language of a particle type from 7 to 12.
static inline lang_blob
lang_blob_of(uint32_t type)
{
	return (lang_blob)(type - LANG_BLOB_FIRST_TYPE);
}

// The language's name, as the report and the summary write it.
static inline const char *
lang_blob_str(lang_blob lang)
{
	static const char *const names[N_LANGS] = {
		"Java", "C#", "Python", "Ruby", "PHP", "Erlang"
	};

	return lang < N_LANGS ? names[lang] : "Unknown";
}
