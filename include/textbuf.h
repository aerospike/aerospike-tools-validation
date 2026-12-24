// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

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
