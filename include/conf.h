// Copyright 2018 Aerospike
// SPDX-License-Identifier: Apache-2.0

#pragma once

//==========================================================
// Public API.
//

bool config_from_files(void *c, const char* instance, const char* cmd_config_fname);
bool config_from_file(void *c, const char* instance, const char* fname, int level);

