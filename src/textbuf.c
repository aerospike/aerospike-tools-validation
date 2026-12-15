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

#include <textbuf.h>

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <utils.h>

//==========================================================
// Local helpers.
//

// Room for n more bytes and the NUL.
static void
reserve(textbuf *tb, size_t n)
{
	if (tb->len + n + 1 <= tb->cap) {
		return;
	}

	size_t cap = tb->cap == 0 ? 512 : tb->cap;

	while (cap < tb->len + n + 1) {
		cap *= 2;
	}

	char *buf = realloc(tb->buf, cap);

	if (buf == NULL) {
		err("Error while allocating %zu bytes of text", cap);
		exit(EXIT_FAILURE);
	}

	tb->buf = buf;
	tb->cap = cap;
}

//==========================================================
// Public API.
//

void
textbuf_append(textbuf *tb, const char *s, size_t n)
{
	reserve(tb, n);
	memcpy(tb->buf + tb->len, s, n);
	tb->len += n;
	tb->buf[tb->len] = 0;
}

void
textbuf_str(textbuf *tb, const char *s)
{
	textbuf_append(tb, s, strlen(s));
}

char *
textbuf_extend(textbuf *tb, size_t n)
{
	reserve(tb, n);

	char *p = tb->buf + tb->len;

	tb->len += n;
	tb->buf[tb->len] = 0;
	return p;
}

void
textbuf_printf(textbuf *tb, const char *format, ...)
{
	char tmp[64];
	va_list args;

	va_start(args, format);
	int n = vsnprintf(tmp, sizeof(tmp), format, args);
	va_end(args);

	if (n < 0) {
		err("Error while formatting text");
		exit(EXIT_FAILURE);
	}

	if ((size_t)n < sizeof(tmp)) {
		textbuf_append(tb, tmp, (size_t)n);
		return;
	}

	reserve(tb, (size_t)n);
	va_start(args, format);
	vsnprintf(tb->buf + tb->len, (size_t)n + 1, format, args);
	va_end(args);
	tb->len += (size_t)n;
}

void
textbuf_free(textbuf *tb)
{
	free(tb->buf);
	*tb = (textbuf){ 0 };
}
