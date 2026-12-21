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

// A growable text buffer, for the report lines and the summary. It stays
// NUL-terminated once anything is appended. A failed allocation logs and exits.

#pragma once

//==========================================================
// Includes.
//

#include <stddef.h>

//==========================================================
// Typedefs & constants.
//

// Starts zeroed: { 0 } is an empty buffer.
typedef struct textbuf_s {
	char *buf;
	size_t len;
	size_t cap;
} textbuf;

//==========================================================
// Public API.
//

void textbuf_append(textbuf *tb, const char *s, size_t n);

void textbuf_str(textbuf *tb, const char *s);

// Makes room for n more bytes, counts them, and returns where they go. The
// caller writes all n.
char *textbuf_extend(textbuf *tb, size_t n);

void textbuf_printf(textbuf *tb, const char *format, ...)
		__attribute__ ((format (printf, 2, 3)));

// Frees the text, and empties the buffer.
void textbuf_free(textbuf *tb);
