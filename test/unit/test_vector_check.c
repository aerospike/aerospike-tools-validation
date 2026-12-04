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

// Checks vector_check() against server 8.2.1's rules, rule by rule and at
// each boundary.

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <vector_check.h>

//==========================================================
// Typedefs & constants.
//

enum {
	FLOAT16 = 1,
	INT32 = 2,
	FLOAT = 3,
	DOUBLE = 4
};

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static uint32_t
ele_sz(uint8_t type)
{
	return type == FLOAT16 ? 2 : type == DOUBLE ? 8 : 4;
}

// A vector of 'dims' zero elements, 'extra' bytes longer than the header says.
// The caller frees it.
static uint8_t *
make_vec(uint8_t version, uint8_t type, uint32_t dims, uint32_t extra,
		uint32_t *sz)
{
	uint32_t n = 6 + dims * ele_sz(type) + extra;
	uint8_t *buf = calloc(1, n);

	buf[0] = version;
	buf[1] = type;
	buf[2] = (uint8_t)dims;
	buf[3] = (uint8_t)(dims >> 8);
	buf[4] = (uint8_t)(dims >> 16);
	buf[5] = (uint8_t)(dims >> 24);
	*sz = n;

	return buf;
}

static void
put_le(uint8_t *p, uint64_t v, uint32_t n)
{
	for (uint32_t i = 0; i < n; i++) {
		p[i] = (uint8_t)(v >> (8 * i));
	}
}

static void
expect(const char *name, const uint8_t *buf, uint32_t sz, vector_result want)
{
	vector_result got = vector_check(buf, sz);

	g_checks++;

	if (got != want) {
		g_failures++;
		fprintf(stderr, "FAIL %s: got %s, want %s\n", name,
				vector_result_str(got), vector_result_str(want));
	}
}


//==========================================================
// Tests.
//

static void
test_structure(void)
{
	uint8_t buf[16] = { 1, FLOAT, 1, 0, 0, 0, 0, 0, 0x80, 0x3f };
	uint32_t sz;

	for (uint32_t n = 0; n < 6; n++) {
		expect("short", buf, n, VECTOR_SHORT);
	}

	expect("valid 1-dim float", buf, 10, VECTOR_OK);

	buf[0] = 0;
	expect("version 0", buf, 10, VECTOR_VERSION);
	buf[0] = 2;
	expect("version 2", buf, 10, VECTOR_VERSION);

	// Version comes before element type.
	buf[0] = 2;
	buf[1] = 9;
	expect("version before element type", buf, 10, VECTOR_VERSION);
	buf[0] = 1;

	uint8_t bad_types[] = { 0, 5, 16, 0xff };

	for (size_t i = 0; i < sizeof(bad_types); i++) {
		buf[1] = bad_types[i];
		expect("element type", buf, 10, VECTOR_ELEMENT_TYPE);
	}

	buf[1] = FLOAT;

	for (uint8_t t = FLOAT16; t <= DOUBLE; t++) {
		uint8_t *v = make_vec(1, t, 0, 0, &sz);

		expect("no dimensions", v, sz, VECTOR_NO_DIMENSIONS);
		free(v);

		// The dimension count is checked before the length.
		v = make_vec(1, t, 0, 8, &sz);
		expect("no dimensions, trailing bytes", v, sz, VECTOR_NO_DIMENSIONS);
		free(v);
	}

	// A huge dimension count is caught before the length is compared, and
	// the elements past the header are never read.
	uint8_t huge[6] = { 1, DOUBLE, 0xff, 0xff, 0xff, 0xff };

	expect("2^32-1 dimensions", huge, 6, VECTOR_TOO_MANY_DIMENSIONS);

	// The orders the cases above leave open. Each buffer holds exactly 'sz'
	// bytes, so ASan catches a read past the value.
	uint8_t bad_hdr[6] = { 2, 9, 0, 0, 0, 0 };

	for (uint32_t n = 1; n < 6; n++) {
		uint8_t *p = malloc(n);

		memcpy(p, bad_hdr, n);
		expect("short before version", p, n, VECTOR_SHORT);
		free(p);
	}

	bad_hdr[0] = 1;
	expect("element type before no dimensions", bad_hdr, 6,
			VECTOR_ELEMENT_TYPE);

	// Three float elements declared, two present.
	static const uint8_t two_of_three[14] = { 1, FLOAT, 3, 0, 0, 0,
			0, 0, 0x80, 0x3f, 0, 0, 0x80, 0x3f };
	uint8_t *p = malloc(sizeof(two_of_three));

	memcpy(p, two_of_three, sizeof(two_of_three));
	expect("size, elements not read", p, sizeof(two_of_three), VECTOR_SIZE);
	p[9] = 0x7f; // the first element is +Inf
	expect("size before non-finite", p, sizeof(two_of_three), VECTOR_SIZE);
	free(p);
}

static void
test_caps(void)
{
	// 2^18 bytes of elements.
	uint32_t caps[] = { 0, 131072, 65536, 65536, 32768 };
	uint32_t sz;

	for (uint8_t t = FLOAT16; t <= DOUBLE; t++) {
		uint8_t *v = make_vec(1, t, caps[t], 0, &sz);

		expect("at the cap", v, sz, VECTOR_OK);
		free(v);

		v = make_vec(1, t, caps[t] + 1, 0, &sz);
		expect("one past the cap", v, sz, VECTOR_TOO_MANY_DIMENSIONS);
		free(v);

		// Too many dimensions comes before size.
		v = make_vec(1, t, caps[t] + 1, 3, &sz);
		expect("past the cap, wrong size", v, sz, VECTOR_TOO_MANY_DIMENSIONS);
		free(v);
	}

	// 2^30 floats take 2^32 bytes, which wraps a 32-bit size to 0. The second
	// count is set only by the top byte of its field.
	static const uint8_t wrap[6] = { 1, FLOAT, 0, 0, 0, 0x40 };
	static const uint8_t top_byte[6] = { 1, FLOAT16, 0, 0, 0, 0x01 };

	expect("2^30 float dimensions", wrap, 6, VECTOR_TOO_MANY_DIMENSIONS);
	expect("2^24 dimensions", top_byte, 6, VECTOR_TOO_MANY_DIMENSIONS);
}

static void
test_size(void)
{
	uint32_t sz;

	for (uint8_t t = FLOAT16; t <= DOUBLE; t++) {
		uint8_t *v = make_vec(1, t, 3, 0, &sz);

		expect("exact size", v, sz, VECTOR_OK);
		expect("one byte short", v, sz - 1, VECTOR_SIZE);
		expect("header only", v, 6, VECTOR_SIZE);
		free(v);

		v = make_vec(1, t, 3, 1, &sz);
		expect("one byte long", v, sz, VECTOR_SIZE);
		free(v);

		v = make_vec(1, t, 3, ele_sz(t), &sz);
		expect("one element long", v, sz, VECTOR_SIZE);
		free(v);
	}
}

static void
test_non_finite(void)
{
	struct {
		uint8_t type;
		uint64_t bits;
		bool finite;
		const char *name;
	} cases[] = {
		{ FLOAT16, 0x3c00, true, "float16 1.0" },
		{ FLOAT16, 0x7bff, true, "float16 max" },
		{ FLOAT16, 0x0001, true, "float16 subnormal" },
		{ FLOAT16, 0x8000, true, "float16 -0" },
		{ FLOAT16, 0x7c00, false, "float16 +Inf" },
		{ FLOAT16, 0xfc00, false, "float16 -Inf" },
		{ FLOAT16, 0x7e00, false, "float16 NaN" },
		{ FLOAT16, 0xfc01, false, "float16 -NaN" },
		{ FLOAT, 0x3f800000, true, "float 1.0" },
		{ FLOAT, 0x7f7fffff, true, "float max" },
		{ FLOAT, 0x00000001, true, "float subnormal" },
		{ FLOAT, 0x7f800000, false, "float +Inf" },
		{ FLOAT, 0xff800000, false, "float -Inf" },
		{ FLOAT, 0x7fc00000, false, "float NaN" },
		{ FLOAT, 0x7f800001, false, "float signaling NaN" },
		{ DOUBLE, 0x3ff0000000000000, true, "double 1.0" },
		{ DOUBLE, 0x7fefffffffffffff, true, "double max" },
		{ DOUBLE, 0x7ff0000000000000, false, "double +Inf" },
		{ DOUBLE, 0xfff0000000000000, false, "double -Inf" },
		{ DOUBLE, 0x7ff8000000000000, false, "double NaN" },
		// Every int32 bit pattern is finite, including the float ones above.
		{ INT32, 0x7f800000, true, "int32 0x7f800000" },
		{ INT32, 0xffffffff, true, "int32 -1" }
	};

	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		uint8_t t = cases[i].type;
		uint32_t esz = ele_sz(t);
		vector_result want = cases[i].finite ? VECTOR_OK : VECTOR_NON_FINITE;
		uint32_t sz;
		uint8_t *v = make_vec(1, t, 4, 0, &sz);

		// First, middle and last element.
		uint32_t at[] = { 0, 2, 3 };

		for (size_t j = 0; j < sizeof(at) / sizeof(at[0]); j++) {
			memset(v + 6, 0, 4 * esz);
			put_le(v + 6 + at[j] * esz, cases[i].bits, esz);
			expect(cases[i].name, v, sz, want);
		}

		free(v);
	}

	// Little-endian: a float +Inf written big-endian is a finite subnormal.
	uint8_t be_inf[10] = { 1, FLOAT, 1, 0, 0, 0, 0x7f, 0x80, 0, 0 };

	expect("float +Inf byte-swapped", be_inf, sizeof(be_inf), VECTOR_OK);
}

static void
test_names(void)
{
	const char *want[VECTOR_N_RESULTS] = {
		"Valid", "Short", "Version", "Element type", "No dimensions",
		"Too many dimensions", "Size", "Non-finite"
	};

	for (int r = 0; r < VECTOR_N_RESULTS; r++) {
		g_checks++;

		if (strcmp(vector_result_str((vector_result)r), want[r]) != 0) {
			g_failures++;
			fprintf(stderr, "FAIL name %d: got %s\n", r,
					vector_result_str((vector_result)r));
		}
	}
}


//==========================================================
// Main.
//

int
main(void)
{
	test_structure();
	test_caps();
	test_size();
	test_non_finite();
	test_names();

	printf("test_vector_check: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
