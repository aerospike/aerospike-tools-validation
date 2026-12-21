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

// Tests of the msgpack parser in msgpack_in.c. Each sample is copied into a
// heap buffer of exactly its size, so AddressSanitizer stops on any read past
// its end.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <msgpack_in.h>

//==========================================================
// Typedefs & constants.
//

typedef struct encoding_s {
	const char *name;
	uint8_t bytes[5];
	uint32_t sz;
} encoding;

// Every encoding of an empty string or blob.
static const encoding EMPTY[] = {
	{ "fixstr", { 0xa0 }, 1 },
	{ "str 8", { 0xd9, 0x00 }, 2 },
	{ "str 16", { 0xda, 0x00, 0x00 }, 3 },
	{ "str 32", { 0xdb, 0x00, 0x00, 0x00, 0x00 }, 5 },
	{ "bin 8", { 0xc4, 0x00 }, 2 },
	{ "bin 16", { 0xc5, 0x00, 0x00 }, 3 },
	{ "bin 32", { 0xc6, 0x00, 0x00, 0x00, 0x00 }, 5 }
};

#define N_EMPTY (sizeof(EMPTY) / sizeof(EMPTY[0]))

// The header of a 2-byte string or blob in every encoding.
static const encoding LEN_2[] = {
	{ "fixstr", { 0xa2 }, 1 },
	{ "str 8", { 0xd9, 0x02 }, 2 },
	{ "str 16", { 0xda, 0x00, 0x02 }, 3 },
	{ "str 32", { 0xdb, 0x00, 0x00, 0x00, 0x02 }, 5 },
	{ "bin 8", { 0xc4, 0x02 }, 2 },
	{ "bin 16", { 0xc5, 0x00, 0x02 }, 3 },
	{ "bin 32", { 0xc6, 0x00, 0x00, 0x00, 0x02 }, 5 }
};

#define N_LEN_2 (sizeof(LEN_2) / sizeof(LEN_2[0]))

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static void
expect(bool ok, const char *what, const char *name)
{
	g_checks++;

	if (! ok) {
		g_failures++;
		fprintf(stderr, "FAIL %s: %s\n", name, what);
	}
}

static uint8_t *
heap_copy(const uint8_t *bytes, uint32_t sz)
{
	uint8_t *buf = malloc(sz);

	memcpy(buf, bytes, sz);

	return buf;
}

// Peeks at and sizes the value at offset off, which ends the buffer, then
// compares the whole buffer with an identical copy.
static void
check_at_end(const char *name, const uint8_t *bytes, uint32_t sz, uint32_t off)
{
	uint8_t *buf0 = heap_copy(bytes, sz);
	uint8_t *buf1 = heap_copy(bytes, sz);

	msgpack_in mp = { .buf = buf0, .buf_sz = sz, .offset = off };

	expect(msgpack_peek_type(&mp) == MSGPACK_TYPE_BYTES, "peek type", name);
	expect(msgpack_sz(&mp) == sz - off, "size", name);

	msgpack_in mp0 = { .buf = buf0, .buf_sz = sz };
	msgpack_in mp1 = { .buf = buf1, .buf_sz = sz };

	expect(msgpack_cmp(&mp0, &mp1) == MSGPACK_CMP_EQUAL, "compare", name);

	free(buf0);
	free(buf1);
}


//==========================================================
// Tests.
//

// The parser took a string's or blob's type from the byte after its header
// before checking the length. For an empty one that ends the buffer, the byte
// is past the end.
static void
test_empty_bytes_at_end(void)
{
	for (uint32_t i = 0; i < N_EMPTY; i++) {
		const encoding *e = &EMPTY[i];
		char name[64];

		// Alone, as the order check compares the last key of a key-ordered map
		// cut short before its value.
		snprintf(name, sizeof(name), "empty %s alone", e->name);
		check_at_end(name, e->bytes, e->sz, 0);

		// The last element of a list: [1, ""].
		uint8_t list[2 + sizeof(e->bytes)] = { 0x92, 0x01 };

		memcpy(list + 2, e->bytes, e->sz);
		snprintf(name, sizeof(name), "empty %s ending a list", e->name);
		check_at_end(name, list, 2 + e->sz, 2);

		// The last value of a map: {1: ""}.
		uint8_t map[2 + sizeof(e->bytes)] = { 0x81, 0x01 };

		memcpy(map + 2, e->bytes, e->sz);
		snprintf(name, sizeof(name), "empty %s ending a map", e->name);
		check_at_end(name, map, 2 + e->sz, 2);
	}
}


// A non-empty string or blob takes its type from its first data byte, in every
// header form: 3 is a string, 23 is GeoJSON and anything else is bytes. Each
// value must equal the same value in every other form. Comparing with a fixed
// value would pass with the wrong type, because the types sort as string <
// bytes < GeoJSON, the same order as their type bytes.
static void
test_type_byte(void)
{
	static const struct {
		uint8_t type;
		msgpack_type want;
	} TYPES[] = {
		{ 3, MSGPACK_TYPE_STRING },
		{ 4, MSGPACK_TYPE_BYTES },
		{ 23, MSGPACK_TYPE_GEOJSON }
	};

	for (uint32_t t = 0; t < sizeof(TYPES) / sizeof(TYPES[0]); t++) {
		uint8_t *bufs[N_LEN_2];
		uint32_t szs[N_LEN_2];
		char name[64];

		for (uint32_t i = 0; i < N_LEN_2; i++) {
			const encoding *e = &LEN_2[i];
			uint8_t value[sizeof(e->bytes) + 2];

			memcpy(value, e->bytes, e->sz);
			value[e->sz] = TYPES[t].type;
			value[e->sz + 1] = 'a';
			szs[i] = e->sz + 2;
			bufs[i] = heap_copy(value, szs[i]);

			msgpack_in mp = { .buf = bufs[i], .buf_sz = szs[i] };

			snprintf(name, sizeof(name), "%s with type byte %u", e->name,
					(unsigned)TYPES[t].type);
			expect(msgpack_peek_type(&mp) == TYPES[t].want, "peek type", name);
			expect(msgpack_sz(&mp) == szs[i], "size", name);
		}

		for (uint32_t i = 0; i < N_LEN_2; i++) {
			for (uint32_t j = 0; j < N_LEN_2; j++) {
				msgpack_in mp0 = { .buf = bufs[i], .buf_sz = szs[i] };
				msgpack_in mp1 = { .buf = bufs[j], .buf_sz = szs[j] };

				snprintf(name, sizeof(name), "%s and %s with type byte %u",
						LEN_2[i].name, LEN_2[j].name, (unsigned)TYPES[t].type);
				expect(msgpack_cmp(&mp0, &mp1) == MSGPACK_CMP_EQUAL, "compare",
						name);
			}
		}

		for (uint32_t i = 0; i < N_LEN_2; i++) {
			free(bufs[i]);
		}
	}
}


//==========================================================
// Main.
//

// A 32-bit length so large that adding the header's size to it wraps 32 bits:
// the value is cut short, and nothing past the buffer may be read.
static void
test_length_wrap(void)
{
	static const uint8_t types[] = { 0xc6, 0xdb, 0xc9 };
	static const uint8_t ok[] = { 0xa2, 0x03, 'a' };

	for (size_t t = 0; t < sizeof(types); t++) {
		for (uint32_t low = 0xf8; low <= 0xff; low++) {
			uint8_t bytes[6] = { types[t], 0xff, 0xff, 0xff, (uint8_t)low, 0x03 };
			// ext 32 at 2^32 - 1 has no type byte, where 1 + len wraps to 0.
			uint32_t sz = types[t] == 0xc9 && low != 0xff ? 6 : 5;
			uint8_t *buf = heap_copy(bytes, sz);
			uint8_t *ok_buf = heap_copy(ok, sizeof(ok));
			char name[48];

			snprintf(name, sizeof(name), "header %02x, length 0xffffff%02x",
					types[t], low);

			msgpack_in mp0 = { .buf = ok_buf, .buf_sz = sizeof(ok) };
			msgpack_in mp1 = { .buf = buf, .buf_sz = sz };

			expect(msgpack_cmp(&mp0, &mp1) == MSGPACK_CMP_ERROR, "compare",
					name);

			msgpack_in mp2 = { .buf = buf, .buf_sz = sz };

			expect(msgpack_cmp(&mp2, &mp0) == MSGPACK_CMP_ERROR,
					"compare, as the first", name);

			msgpack_in mp = { .buf = buf, .buf_sz = sz };
			uint32_t len;
			msgpack_ext ext;

			expect(types[t] == 0xc9 ? ! msgpack_get_ext(&mp, &ext) :
					msgpack_get_bin(&mp, &len) == NULL, "get", name);

			uint32_t count = 1;
			bool nonstorage;
			bool not_compact;

			expect(msgpack_parse(buf, buf + sz, &count, NULL, &nonstorage,
					&not_compact) == NULL, "parse", name);

			free(buf);
			free(ok_buf);
		}
	}
}

int
main(void)
{
	test_empty_bytes_at_end();
	test_type_byte();
	test_length_wrap();

	printf("test_msgpack_in: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
