/*
 * Copyright 2026 Aerospike, Inc.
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

// An LD_PRELOAD library for test_options.sh: free() reports, on standard
// error, a block that still holds the text of FREE_SCAN_MARKER, so a test can
// check that a password is wiped before its buffer is freed. glibc only.

#ifdef __linux__

#define _GNU_SOURCE
#include <malloc.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void __libc_free(void *p);

void
free(void *p)
{
	if (p != NULL) {
		const char *marker = getenv("FREE_SCAN_MARKER");

		if (marker != NULL && marker[0] != '\0' &&
				memmem(p, malloc_usable_size(p), marker, strlen(marker)) != NULL) {
			static const char msg[] = "free_scan: a freed block holds the marker\n";

			if (write(STDERR_FILENO, msg, sizeof(msg) - 1) < 0) {
				// Nothing to do: the test then sees no line.
			}
		}
	}

	__libc_free(p);
}

#endif
