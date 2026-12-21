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

// Loads the benchmark data: valid records of one shape into the set of that
// name in namespace test, with integer keys 0 to records - 1, from several
// threads. Loading again with more records keeps the ones already there.
//
// bench_load -h host -s shape -n records
//
// Shapes:
//   scalar    an integer, a 20-byte string and a double; no list or map
//   lists     an unordered list of 50 integers, an ordered list of 20, and a
//             string
//   maps50    an unordered map of 50 string keys to integers
//   maps500   an unordered map of 500 string keys to integers
//   kmaps500  a key-ordered map of 500 string keys to integers
//   mixed     a list of 20 integers, an unordered map of 100 string keys, and
//             an integer

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_record.h>

#include "test_buf.h"

#define N_THREADS 8
#define AS_STRING 3

static const char *g_host;
static const char *g_shape;
static uint32_t g_n;
static aerospike g_as;

static void
mp_list(tbuf *tb, uint32_t n)
{
	if (n < 16) {
		tb_u8(tb, (uint8_t)(0x90 | n));
	}
	else {
		tb_u8(tb, 0xdc);
		tb_be(tb, n, 2);
	}
}

static void
mp_map(tbuf *tb, uint32_t n)
{
	if (n < 16) {
		tb_u8(tb, (uint8_t)(0x80 | n));
	}
	else {
		tb_u8(tb, 0xde);
		tb_be(tb, n, 2);
	}
}

static void
mp_int(tbuf *tb, uint32_t v)
{
	if (v < 128) {
		tb_u8(tb, (uint8_t)v);
	}
	else {
		tb_u8(tb, 0xcd);
		tb_be(tb, v, 2);
	}
}

// A string, with the Aerospike type byte inside the msgpack string.
static void
mp_str(tbuf *tb, const char *s)
{
	uint32_t len = (uint32_t)strlen(s) + 1;

	tb_u8(tb, (uint8_t)(0xa0 | len));
	tb_u8(tb, AS_STRING);
	tb_raw(tb, s, len - 1);
}

static void
ordered_flags(tbuf *tb)
{
	tb_raw(tb, (const uint8_t[]){ 0xc7, 0x00, 0x01 }, 3);
}

// A map of n string keys "k0000"... to integers, unordered or key-ordered.
static void
string_map(tbuf *tb, uint32_t n, uint32_t seed, bool key_ordered)
{
	char key[16];

	mp_map(tb, n + (key_ordered ? 1 : 0));

	if (key_ordered) {
		ordered_flags(tb);
		tb_u8(tb, 0xc0);
	}

	for (uint32_t i = 0; i < n; i++) {
		// Unordered maps keep their keys in no order.
		uint32_t k = key_ordered ? i : (i * 7919 + seed) % n;

		snprintf(key, sizeof(key), "k%04u", k);
		mp_str(tb, key);
		mp_int(tb, (i + seed) % 1000);
	}
}

static void
int_list(tbuf *tb, uint32_t n, uint32_t seed, bool ordered)
{
	mp_list(tb, n + (ordered ? 1 : 0));

	if (ordered) {
		ordered_flags(tb);
	}

	for (uint32_t i = 0; i < n; i++) {
		mp_int(tb, ordered ? i * 3 + seed % 3 : (i * 37 + seed) % 1000);
	}
}

static void
fill(as_record *rec, tbuf *b, uint32_t i)
{
	if (strcmp(g_shape, "scalar") == 0) {
		as_record_set_int64(rec, "i", i);
		as_record_set_str(rec, "s", "abcdefghijklmnopqrst");
		as_record_set_double(rec, "d", i * 0.5);
	}
	else if (strcmp(g_shape, "lists") == 0) {
		int_list(&b[0], 50, i, false);
		int_list(&b[1], 20, i, true);
		as_record_set_raw_typep(rec, "l", b[0].buf, b[0].sz, AS_BYTES_LIST, false);
		as_record_set_raw_typep(rec, "ol", b[1].buf, b[1].sz, AS_BYTES_LIST, false);
		as_record_set_str(rec, "s", "abcdefghijklmnopqrst");
	}
	else if (strcmp(g_shape, "maps50") == 0) {
		string_map(&b[0], 50, i, false);
		as_record_set_raw_typep(rec, "m", b[0].buf, b[0].sz, AS_BYTES_MAP, false);
	}
	else if (strcmp(g_shape, "maps500") == 0) {
		string_map(&b[0], 500, i, false);
		as_record_set_raw_typep(rec, "m", b[0].buf, b[0].sz, AS_BYTES_MAP, false);
	}
	else if (strcmp(g_shape, "kmaps500") == 0) {
		string_map(&b[0], 500, i, true);
		as_record_set_raw_typep(rec, "m", b[0].buf, b[0].sz, AS_BYTES_MAP, false);
	}
	else if (strcmp(g_shape, "mixed") == 0) {
		int_list(&b[0], 20, i, false);
		string_map(&b[1], 100, i, false);
		as_record_set_raw_typep(rec, "l", b[0].buf, b[0].sz, AS_BYTES_LIST, false);
		as_record_set_raw_typep(rec, "m", b[1].buf, b[1].sz, AS_BYTES_MAP, false);
		as_record_set_int64(rec, "i", i);
	}
	else {
		fprintf(stderr, "unknown shape %s\n", g_shape);
		exit(2);
	}
}

static void *
writer(void *arg)
{
	uint32_t t = (uint32_t)(uintptr_t)arg;
	uint32_t failures = 0;

	for (uint32_t i = t; i < g_n; i += N_THREADS) {
		tbuf b[2] = { { 0 }, { 0 } };
		as_record rec;
		as_key key;
		as_error err;

		as_record_init(&rec, 3);
		fill(&rec, b, i);
		as_key_init_int64(&key, "test", g_shape, i);

		if (aerospike_key_put(&g_as, &err, NULL, &key, &rec) != AEROSPIKE_OK &&
				failures++ < 3) {
			fprintf(stderr, "put %u: %d %s\n", i, err.code, err.message);
		}

		as_record_destroy(&rec);
		free(b[0].buf);
		free(b[1].buf);
	}

	return (void *)(uintptr_t)failures;
}

int
main(int argc, char **argv)
{
	for (int i = 1; i + 1 < argc; i += 2) {
		if (strcmp(argv[i], "-h") == 0) {
			g_host = argv[i + 1];
		}
		else if (strcmp(argv[i], "-s") == 0) {
			g_shape = argv[i + 1];
		}
		else if (strcmp(argv[i], "-n") == 0) {
			g_n = (uint32_t)strtoul(argv[i + 1], NULL, 10);
		}
	}

	if (g_host == NULL || g_shape == NULL || g_n == 0) {
		fprintf(stderr, "usage: bench_load -h host -s shape -n records\n");
		return 2;
	}

	as_config conf;
	as_error err;

	as_config_init(&conf);
	as_config_add_host(&conf, g_host, 3000);
	aerospike_init(&g_as, &conf);

	if (aerospike_connect(&g_as, &err) != AEROSPIKE_OK) {
		fprintf(stderr, "connect: %d %s\n", err.code, err.message);
		return 1;
	}

	pthread_t threads[N_THREADS];
	uintptr_t failures = 0;

	for (uint32_t t = 0; t < N_THREADS; t++) {
		pthread_create(&threads[t], NULL, writer, (void *)(uintptr_t)t);
	}

	for (uint32_t t = 0; t < N_THREADS; t++) {
		void *res;

		pthread_join(threads[t], &res);
		failures += (uintptr_t)res;
	}

	aerospike_close(&g_as, &err);
	aerospike_destroy(&g_as);
	printf("%s: %u records, %lu failures\n", g_shape, g_n,
			(unsigned long)failures);

	return failures == 0 ? 0 : 1;
}
