// Copyright 2026 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <stdbool.h>
#include <stdint.h>

#define AS_STR_TYPE 3
#define AS_BLOB_TYPE 4

typedef struct walk_result_s {
	uint32_t server_depth;
	uint32_t strict_depth;
	bool invalid_key;
	bool corrupt;
	bool padding;
} walk_result;

typedef enum {
	REF_OK,
	REF_STRICT_ONLY,
	REF_OVER,
	N_REF_CLASSES
} ref_class;

extern const char *ref_class_names[N_REF_CLASSES];

void reference_walk(const uint8_t *buf, uint32_t sz, walk_result *res);
ref_class ref_classify(const walk_result *res, uint32_t max_depth);
