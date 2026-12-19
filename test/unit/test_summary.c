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

// Tests the status line, the progress bar, the summary line and the summary
// tables against the formats of the product specification and the PRD's
// mockup.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <summary.h>

static uint32_t g_checks;
static uint32_t g_failures;


//==========================================================
// Helpers.
//

static void
check_str(const char *name, const char *got, const char *want)
{
	g_checks++;

	if (strcmp(got, want) != 0) {
		g_failures++;
		fprintf(stderr, "FAIL %s:\n  got  %s\n  want %s\n", name, got, want);
	}
}

static void
check_u64(const char *name, uint64_t got, uint64_t want)
{
	g_checks++;

	if (got != want) {
		g_failures++;
		fprintf(stderr, "FAIL %s: got %llu, want %llu\n", name,
				(unsigned long long)got, (unsigned long long)want);
	}
}

static void
check_has(const char *name, const char *text, const char *part, bool want)
{
	g_checks++;

	if ((strstr(text, part) != NULL) != want) {
		g_failures++;
		fprintf(stderr, "FAIL %s: %s \"%s\" in:\n%s\n", name,
				want ? "no" : "unexpected", part, text);
	}
}

// The validation run of the PRD's mockup.
static run_summary
mockup(void)
{
	run_summary s = {
		.check_map_keys = true,
		.lang_checked = true,
		.records_scanned = 1000,
		.records_with_findings = 7,
		.node_count = 3,
		.output_bytes = 2692,
		.lists = { .count = 40, .cannot_fix = 1, .need_fix = 3, .nf_order = 2,
				.nf_padding = 1, .cf_invalidkey = 1 },
		.maps = { .count = 15, .cannot_fix = 2, .cf_dupkey = 1,
				.cf_invalidkey = 1 },
		.max_depth = 64,
		.deepest = 65,
		.depth_over = 1,
		.vectors = { .bins = 3 },
		.langs = { .bins = 1 }
	};

	s.vectors.results[VECTOR_OK] = 2;
	s.vectors.results[VECTOR_SIZE] = 1;
	s.vectors.cdt_bins = 1;
	s.langs.results[LANG_JAVA] = 1;

	return s;
}


//==========================================================
// Tests.
//

static void
test_progress(void)
{
	progress p = { .scanned = 420, .total = 1000, .rate = 842,
			.with_findings = 2, .output_bytes = 713 };
	char line[PROGRESS_LINE_SZ];

	check_u64("percent", progress_percent(&p), 42);
	check_u64("eta", (uint64_t)progress_eta(&p), 1);
	progress_status(line, sizeof(line), &p, "2026-12-08T22:12:30Z");
	check_str("status line, the mockup's", line,
			"{\"version\":1,\"type\":\"status\",\"ts\":\"2026-12-08T22:12:30Z\","
			"\"percent_complete\":42,\"records_scanned\":420,"
			"\"records_total\":1000,\"records_per_second\":842,"
			"\"records_with_findings\":2,\"output_bytes\":713,\"eta_seconds\":1}");

	// The total is an estimate: past it, the scan isn't done.
	p.scanned = 1200;
	check_u64("percent past the total", progress_percent(&p), 99);
	check_u64("eta past the total", (uint64_t)progress_eta(&p), 0);

	// No total: no percent, no records_total and no eta_seconds.
	p = (progress){ .scanned = 50, .rate = 25 };
	check_u64("percent without a total", progress_percent(&p), 0);
	g_checks++;

	if (progress_eta(&p) != -1) {
		g_failures++;
		fprintf(stderr, "FAIL eta without a total\n");
	}

	progress_status(line, sizeof(line), &p, "2026-12-08T22:12:30Z");
	check_str("status line without a total", line,
			"{\"version\":1,\"type\":\"status\",\"ts\":\"2026-12-08T22:12:30Z\","
			"\"percent_complete\":0,\"records_scanned\":50,"
			"\"records_per_second\":25,\"records_with_findings\":0,"
			"\"output_bytes\":0}");

	// Without a rate, the time left is unknown.
	p = (progress){ .scanned = 10, .total = 100 };
	progress_status(line, sizeof(line), &p, "t");
	check_has("status line without a rate", line, "eta_seconds", false);
	check_has("status line without a rate", line, "\"records_total\":100",
			true);
}

static void
test_bar(void)
{
	char bar[PROGRESS_LINE_SZ];
	progress p = { .scanned = 500, .total = 1000, .rate = 50 };

	progress_bar(bar, sizeof(bar), &p, 0);
	check_str("bar, half way", bar, "Scanning [\u2588\u2588\u2588\u2588\u2588"
			"\u2588\u2588\u2588\u2588\u2588\u2588\u2588\u2588\u2588\u2588\u2588"
			"\u2588\u2588\u2588\u2588\u2591\u2591\u2591\u2591\u2591\u2591\u2591"
			"\u2591\u2591\u2591\u2591\u2591\u2591\u2591\u2591\u2591\u2591\u2591"
			"\u2591\u2591] 500/1000 (50%) 50 rec/s, 10s left");

	// Done, the count is its own total, and the bar is full.
	p = (progress){ .scanned = 990, .total = 1000, .rate = 842, .done = true };
	progress_bar(bar, sizeof(bar), &p, 0);
	check_has("bar, done", bar, "] 990/990 (100%) 842 rec/s", true);
	check_has("bar, done", bar, "\u2591", false);
	check_has("bar, done", bar, "left", false);

	p = (progress){ .scanned = 50, .rate = 25 };
	progress_bar(bar, sizeof(bar), &p, 0);
	check_str("bar without a total", bar, "Scanning 50 records, 25 rec/s");

	// On a terminal of 60 columns, the line takes 59: "Scanning [" and "]"
	// are 11 of them, the counts 34, and the bar the 14 left.
	p = (progress){ .scanned = 500, .total = 1000, .rate = 50 };
	progress_bar(bar, sizeof(bar), &p, 60);
	check_str("bar, 60 columns", bar, "Scanning [███████░░░░░░░] 500/1000 (50%) "
			"50 rec/s, 10s left");

	// Too narrow for a bar of 10: the counts alone, cut to fit.
	progress_bar(bar, sizeof(bar), &p, 45);
	check_str("bar, 45 columns", bar,
			"Scanning 500/1000 (50%) 50 rec/s, 10s left");
	progress_bar(bar, sizeof(bar), &p, 30);
	check_str("bar, 30 columns", bar, "Scanning 500/1000 (50%) 50 re");

	p = (progress){ .scanned = 50, .rate = 25 };
	progress_bar(bar, sizeof(bar), &p, 20);
	check_str("bar without a total, 20 columns", bar, "Scanning 50 records");
}

static void
test_summary_json(void)
{
	run_summary s = mockup();
	char *line = summary_json(&s, "2026-12-08T22:12:40Z");

	check_str("summary line, the mockup's", line,
			"{\"version\":1,\"type\":\"summary\",\"ts\":\"2026-12-08T22:12:40Z\","
			"\"mode\":\"validate\",\"records_scanned\":1000,"
			"\"records_with_findings\":7,\"node_count\":3,\"output_bytes\":2692,"
			"\"lists\":{\"total\":40,\"unfixable\":1,\"need_fix\":3,\"fixed\":0,"
			"\"fix_failed\":0,\"fix_skipped\":0,\"reasons\":{\"Order\":2,"
			"\"Padding\":1,\"Has non-storage\":0,\"Invalid Keys\":1,"
			"\"Corrupted\":0}},\"maps\":{\"total\":15,\"unfixable\":2,"
			"\"need_fix\":0,\"fixed\":0,\"fix_failed\":0,\"fix_skipped\":0,"
			"\"reasons\":{\"Order\":0,\"Padding\":0,\"Has duplicate keys\":1,"
			"\"Has non-storage\":0,\"Invalid Keys\":1,\"Corrupted\":0}},"
			"\"depth\":{\"rejected_by_server\":1,\"only_via_empty\":0,"
			"\"deepest\":65,\"fix_skipped\":0},\"vectors\":{\"mode\":\"validate\","
			"\"bins\":3,\"valid\":2,\"malformed\":1,\"reasons\":{\"Short\":0,"
			"\"Version\":0,\"Element type\":0,\"No dimensions\":0,"
			"\"Too many dimensions\":0,\"Size\":1,\"Non-finite\":0},\"fixed\":0,"
			"\"fix_failed\":0,\"cdt_bins\":1,\"cdt_fixed\":0,"
			"\"cdt_fix_failed\":0,\"list_fixes_skipped\":0},"
			"\"language_blobs\":{\"mode\":\"validate\",\"bins\":1,\"reasons\":{"
			"\"Java\":1,\"C#\":0,\"Python\":0,\"Ruby\":0,\"PHP\":0,\"Erlang\":0},"
			"\"fixed\":0,\"fix_failed\":0,\"cdt_bins\":0,\"cdt_fixed\":0,"
			"\"cdt_fix_failed\":0}}");
	free(line);

	// Each fix option sets its own mode, and any of them the run's.
	s.lang_fix = true;
	line = summary_json(&s, "t");
	check_has("language blob fix", line, "\"mode\":\"fix\",\"records", true);
	check_has("language blob fix", line, "\"vectors\":{\"mode\":\"validate\"",
			true);
	check_has("language blob fix", line,
			"\"language_blobs\":{\"mode\":\"fix\"", true);
	free(line);

	// Without the map key check, and in the depth-only and vector-only
	// modes, the counts of the checks that didn't run are left out.
	s.check_map_keys = false;
	s.lang_checked = false;
	line = summary_json(&s, "t");
	check_has("no map key check", line, "Invalid Keys", false);
	check_has("no language blob check", line, "language_blobs", false);
	check_has("not a recheck", line, "records_requested", false);
	free(line);

	// A --recheck run's three counts end the line.
	s.recheck = true;
	s.records_requested = 12;
	s.records_not_found = 1;
	s.records_changed = 3;
	line = summary_json(&s, "t");
	check_has("recheck counts", line, ",\"records_requested\":12,"
			"\"records_not_found\":1,\"records_changed\":3}", true);
	free(line);
}

static void
test_summary_text(void)
{
	run_summary s = mockup();
	char *text = summary_text(&s);

	check_str("summary tables, the mockup's data", text,
			"Found 7 records with findings on 3 nodes, 2692 bytes written\n"
			"\n"
			"CDT mode: validate\n"
			"CDT    Total  Unfixable  Need fix  Fixed  Fix failed  Fix skipped  "
			"Order  Padding  Has duplicate keys  Has non-storage  Invalid Keys  "
			"Corrupted\n"
			"Lists     40          1         3      0           0            0  "
			"    2        1                   -                0             1  "
			"        0\n"
			"Maps      15          2         0      0           0            0  "
			"    0        0                   1                0             1  "
			"        0\n"
			"\n"
			"Nested deeper than 64 levels: 1 rejected by server 8.2+, 0 only via "
			"empty lists/maps. Deepest: more than 64 levels.\n"
			"\n"
			"Vector mode: validate\n"
			"Vector bins  Valid  Malformed  Fixed  Fix failed  "
			"List/Map bins with vector bytes  Fixed  Fix failed\n"
			"          3      2          1      0           0  "
			"                              1      0           0\n"
			"Malformed: Short 0, Version 0, Element type 0, No dimensions 0, "
			"Too many dimensions 0, Size 1, Non-finite 0\n"
			"\n"
			"Language blob mode: validate\n"
			"Language blob bins  Fixed  Fix failed  "
			"List/Map bins with language blobs  Fixed  Fix failed\n"
			"                 1      0           0  "
			"                                0      0           0\n"
			"Language blob bins: Java 1, C# 0, Python 0, Ruby 0, PHP 0, "
			"Erlang 0\n");
	free(text);

	// A fix run adds the skipped list fixes, and singulars read as such.
	s.cdt_fix = true;
	s.records_with_findings = 1;
	s.node_count = 1;
	s.deepest = 1;
	s.depth_fix_skipped = 1;
	s.list_fixes_skipped_vector = 2;
	text = summary_text(&s);
	check_has("fix run", text, "Found 1 record with findings on 1 node,", true);
	check_has("fix run", text, "CDT mode: fix", true);
	check_has("fix run", text, "lists/maps, 1 list/map fix skipped. "
			"Deepest: 1 level.", true);
	check_has("fix run", text, "List fixes skipped for vector findings: 2\n",
			true);
	free(text);

	s.check_map_keys = false;
	s.lang_checked = false;
	text = summary_text(&s);
	check_has("no map key check", text, "Invalid Keys", false);
	check_has("no language blob check", text, "Language blob", false);
	free(text);

	s.recheck = true;
	s.records_requested = 1;
	s.records_not_found = 0;
	s.records_changed = 1;
	text = summary_text(&s);
	check_has("recheck line", text, "1 record requested from the report: 0 not "
			"found, 1 changed since it was written\nFound ", true);
	free(text);
}


//==========================================================
// Main.
//

int
main(void)
{
	test_progress();
	test_bar();
	test_summary_json();
	test_summary_text();

	printf("test_summary: %u checks, %u failures\n", g_checks, g_failures);

	return g_failures == 0 ? 0 : 1;
}
