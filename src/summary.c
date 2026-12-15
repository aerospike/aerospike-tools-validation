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

#include <summary.h>

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <lang_blob.h>
#include <utils.h>
#include <vector_check.h>


//==========================================================
// Typedefs & constants.
//

typedef struct strbuf_s {
	char *buf;
	size_t len;
	size_t cap;
} strbuf;

// The widest table: the CDT one.
#define MAX_COLS 13
#define MAX_ROWS 2
#define CELL_SZ 24

typedef struct table_s {
	uint32_t n_cols;
	uint32_t n_rows;
	bool label_col; // the first column holds row labels, left-aligned
	const char *head[MAX_COLS];
	char cells[MAX_ROWS][MAX_COLS][CELL_SZ];
} table;


//==========================================================
// Forward declarations.
//

static void sb_printf(strbuf *sb, const char *format, ...)
		__attribute__ ((format (printf, 2, 3)));
static void fit(char *line, size_t max_len);
static const char *plural(uint64_t n, const char *one, const char *many);
static void cdt_table(strbuf *sb, const run_summary *s);
static void vector_section(strbuf *sb, const run_summary *s);
static void lang_section(strbuf *sb, const run_summary *s);


//==========================================================
// Public API.
//

void
summary_init(run_summary *s, const backup_config *conf, uint32_t node_count)
{
	*s = (run_summary){
		.cdt_fix = conf->cdt_fix,
		.vector_fix = conf->vector_fix,
		.lang_fix = conf->lang_fix,
		.check_map_keys = conf->check_map_keys,
		.lang_checked = ! conf->cdt_depth_only && ! conf->vector_only,
		.records_scanned = conf->rec_count_checked,
		.records_with_findings = conf->rec_count_total,
		.node_count = node_count,
		.output_bytes = conf->byte_count_total,
		.lists = conf->cdt_list,
		.maps = conf->cdt_map,
		.max_depth = conf->cdt_max_depth,
		.deepest = conf->cdt_deepest,
		.depth_over = conf->cdt_depth_over,
		.depth_over_strict = conf->cdt_depth_over_strict,
		.depth_fix_skipped = conf->cdt_fix_skipped_depth,
		.vectors = conf->vector,
		.list_fixes_skipped_vector = conf->cdt_fix_skipped_vector,
		.langs = conf->lang,
		.recheck = conf->recheck_file != NULL,
		.records_requested = conf->recheck_v.size,
		.records_not_found = conf->recheck_not_found,
		.records_changed = conf->recheck_changed
	};
}

uint32_t
progress_percent(const progress *p)
{
	if (p->done) {
		return 100;
	}

	if (p->total == 0) {
		return 0;
	}

	// The total is an estimate, which the scan can pass.
	uint64_t percent = p->scanned * 100 / p->total;

	return percent > 99 ? 99 : (uint32_t)percent;
}

int64_t
progress_eta(const progress *p)
{
	if (p->done) {
		return 0;
	}

	if (p->total == 0 || p->rate == 0) {
		return -1;
	}

	uint64_t left = p->scanned >= p->total ? 0 : p->total - p->scanned;

	return (int64_t)((left + p->rate - 1) / p->rate);
}

void
progress_status(char *out, size_t out_sz, const progress *p, const char *ts)
{
	int64_t eta = progress_eta(p);
	char total[48] = "";
	char eta_str[48] = "";

	if (p->total != 0) {
		snprintf(total, sizeof(total), ",\"records_total\":%" PRIu64, p->total);
	}

	if (eta >= 0) {
		snprintf(eta_str, sizeof(eta_str), ",\"eta_seconds\":%" PRId64, eta);
	}

	snprintf(out, out_sz, "{\"version\":%d,\"type\":\"status\",\"ts\":\"%s\","
			"\"percent_complete\":%u,\"records_scanned\":%" PRIu64 "%s,"
			"\"records_per_second\":%" PRIu64 ",\"records_with_findings\":%"
			PRIu64 ",\"output_bytes\":%" PRIu64 "%s}", STATUS_VERSION, ts,
			progress_percent(p), p->scanned, total, p->rate, p->with_findings,
			p->output_bytes, eta_str);
}

void
progress_bar(char *out, size_t out_sz, const progress *p, uint32_t cols)
{
	// The last column is left free: writing it makes some terminals wrap.
	size_t max_len = cols == 0 ? SIZE_MAX : cols - 1;

	if (p->total == 0 && ! p->done) {
		snprintf(out, out_sz, "Scanning %" PRIu64 " records, %" PRIu64 " rec/s",
				p->scanned, p->rate);
		fit(out, max_len);
		return;
	}

	uint32_t percent = progress_percent(p);
	// Once done, the count is the total.
	uint64_t total = p->done ? p->scanned : p->total;
	char counts[160];
	size_t n = (size_t)snprintf(counts, sizeof(counts), " %" PRIu64 "/%" PRIu64
			" (%u%%) %" PRIu64 " rec/s", p->scanned, total, percent, p->rate);
	int64_t eta = progress_eta(p);

	if (! p->done && eta >= 0 && n < sizeof(counts)) {
		char eta_str[ETA_BUF_SIZE];

		format_eta(eta > INT32_MAX ? INT32_MAX : (int32_t)eta, eta_str,
				sizeof(eta_str));
		snprintf(counts + n, sizeof(counts) - n, ", %s left", eta_str);
	}

	// "Scanning [", "]" and the counts, around the bar.
	size_t around = sizeof("Scanning [") - 1 + 1 + strlen(counts);
	size_t width = PROGRESS_BAR_WIDTH;

	if (max_len < around + PROGRESS_BAR_MIN_WIDTH) {
		snprintf(out, out_sz, "Scanning%s", counts);
		fit(out, max_len);
		return;
	}

	if (max_len - around < width) {
		width = max_len - around;
	}

	size_t filled = percent * width / 100;
	size_t off = (size_t)snprintf(out, out_sz, "Scanning [");

	for (size_t i = 0; i < width && off < out_sz; i++) {
		off += (size_t)snprintf(out + off, out_sz - off, "%s",
				i < filled ? "█" : "░");
	}

	if (off < out_sz) {
		snprintf(out + off, out_sz - off, "]%s", counts);
	}
}

char *
summary_json(const run_summary *s, const char *ts)
{
	strbuf sb = { 0 };
	const cdt_stats *cdts[] = { &s->lists, &s->maps };
	const char *cdt_names[] = { "lists", "maps" };

	sb_printf(&sb, "{\"version\":%d,\"type\":\"summary\",\"ts\":\"%s\","
			"\"mode\":\"%s\",\"records_scanned\":%" PRIu64 ","
			"\"records_with_findings\":%" PRIu64 ",\"node_count\":%u,"
			"\"output_bytes\":%" PRIu64, STATUS_VERSION, ts,
			s->cdt_fix || s->vector_fix || s->lang_fix ? "fix" : "validate",
			s->records_scanned, s->records_with_findings, s->node_count,
			s->output_bytes);

	for (uint32_t i = 0; i < 2; i++) {
		const cdt_stats *st = cdts[i];

		sb_printf(&sb, ",\"%s\":{\"total\":%" PRIu64 ",\"unfixable\":%" PRIu64
				",\"need_fix\":%" PRIu64 ",\"fixed\":%" PRIu64 ",\"fix_failed\":%"
				PRIu64 ",\"fix_skipped\":%" PRIu64 ",\"reasons\":{\"Order\":%"
				PRIu64 ",\"Padding\":%" PRIu64, cdt_names[i], st->count,
				st->cannot_fix, st->need_fix, st->fixed, st->nf_failed,
				st->fix_skipped, st->nf_order, st->nf_padding);

		// Only maps have duplicate keys.
		if (st == &s->maps) {
			sb_printf(&sb, ",\"Has duplicate keys\":%" PRIu64, st->cf_dupkey);
		}

		sb_printf(&sb, ",\"Has non-storage\":%" PRIu64, st->cf_nonstorage);

		if (s->check_map_keys) {
			sb_printf(&sb, ",\"Invalid Keys\":%" PRIu64, st->cf_invalidkey);
		}

		sb_printf(&sb, ",\"Corrupted\":%" PRIu64 "}}", st->cf_corrupt);
	}

	sb_printf(&sb, ",\"depth\":{\"rejected_by_server\":%" PRIu64
			",\"only_via_empty\":%" PRIu64 ",\"deepest\":%u,\"fix_skipped\":%"
			PRIu64 "}", s->depth_over, s->depth_over_strict, s->deepest,
			s->depth_fix_skipped);

	const vector_stats *vs = &s->vectors;

	sb_printf(&sb, ",\"vectors\":{\"mode\":\"%s\",\"bins\":%" PRIu64
			",\"valid\":%" PRIu64 ",\"malformed\":%" PRIu64 ",\"reasons\":{",
			s->vector_fix ? "fix" : "validate", vs->bins,
			vs->results[VECTOR_OK], vector_stats_malformed(vs));

	for (int r = VECTOR_OK + 1; r < VECTOR_N_RESULTS; r++) {
		sb_printf(&sb, "%s\"%s\":%" PRIu64, r == VECTOR_OK + 1 ? "" : ",",
				vector_result_str((vector_result)r), vs->results[r]);
	}

	sb_printf(&sb, "},\"fixed\":%" PRIu64 ",\"fix_failed\":%" PRIu64
			",\"cdt_bins\":%" PRIu64 ",\"cdt_fixed\":%" PRIu64
			",\"cdt_fix_failed\":%" PRIu64 ",\"list_fixes_skipped\":%" PRIu64 "}",
			vs->fixed, vs->fix_failed, vs->cdt_bins, vs->cdt_fixed,
			vs->cdt_fix_failed, s->list_fixes_skipped_vector);

	if (s->lang_checked) {
		const lang_stats *ls = &s->langs;

		sb_printf(&sb, ",\"language_blobs\":{\"mode\":\"%s\",\"bins\":%" PRIu64
				",\"reasons\":{", s->lang_fix ? "fix" : "validate", ls->bins);

		for (int l = 0; l < N_LANGS; l++) {
			sb_printf(&sb, "%s\"%s\":%" PRIu64, l == 0 ? "" : ",",
					lang_blob_str((lang_blob)l), ls->results[l]);
		}

		sb_printf(&sb, "},\"fixed\":%" PRIu64 ",\"fix_failed\":%" PRIu64
				",\"cdt_bins\":%" PRIu64 ",\"cdt_fixed\":%" PRIu64
				",\"cdt_fix_failed\":%" PRIu64 "}", ls->fixed, ls->fix_failed,
				ls->cdt_bins, ls->cdt_fixed, ls->cdt_fix_failed);
	}

	if (s->recheck) {
		sb_printf(&sb, ",\"records_requested\":%" PRIu64 ",\"records_not_found\":%"
				PRIu64 ",\"records_changed\":%" PRIu64, s->records_requested,
				s->records_not_found, s->records_changed);
	}

	sb_printf(&sb, "}");

	return sb.buf;
}

char *
summary_text(const run_summary *s)
{
	strbuf sb = { 0 };

	if (s->recheck) {
		sb_printf(&sb, "Rechecked %" PRIu64 " %s from the report: %" PRIu64
				" not found, %" PRIu64 " changed since it was written\n",
				s->records_requested,
				plural(s->records_requested, "record", "records"),
				s->records_not_found, s->records_changed);
	}

	sb_printf(&sb, "Found %" PRIu64 " %s with findings on %u %s, %" PRIu64
			" %s written\n", s->records_with_findings,
			plural(s->records_with_findings, "record", "records"), s->node_count,
			plural(s->node_count, "node", "nodes"), s->output_bytes,
			plural(s->output_bytes, "byte", "bytes"));

	sb_printf(&sb, "\nCDT mode: %s\n", s->cdt_fix ? "fix" : "validate");
	cdt_table(&sb, s);

	sb_printf(&sb, "\nNested deeper than %u levels: %" PRIu64 " rejected by "
			"server 8.2+, %" PRIu64 " only via empty lists/maps", s->max_depth,
			s->depth_over, s->depth_over_strict);

	if (s->cdt_fix) {
		sb_printf(&sb, ", %" PRIu64 " list/map %s skipped", s->depth_fix_skipped,
				plural(s->depth_fix_skipped, "fix", "fixes"));
	}

	if (s->deepest > s->max_depth) {
		sb_printf(&sb, ". Deepest: more than %u levels.\n", s->max_depth);
	}
	else {
		sb_printf(&sb, ". Deepest: %u %s.\n", s->deepest,
				plural(s->deepest, "level", "levels"));
	}

	vector_section(&sb, s);

	if (s->lang_checked) {
		lang_section(&sb, s);
	}

	return sb.buf;
}


//==========================================================
// Local helpers.
//

static void
sb_printf(strbuf *sb, const char *format, ...)
{
	va_list args;

	va_start(args, format);

	int n = vsnprintf(NULL, 0, format, args);

	va_end(args);

	if (n < 0) {
		err("Error while formatting the summary");
		exit(EXIT_FAILURE);
	}

	size_t need = sb->len + (size_t)n + 1;

	if (need > sb->cap) {
		sb->cap = need * 2;
		sb->buf = realloc(sb->buf, sb->cap);

		if (sb->buf == NULL) {
			err("Error while allocating %zu bytes for the summary", sb->cap);
			exit(EXIT_FAILURE);
		}
	}

	va_start(args, format);
	vsnprintf(sb->buf + sb->len, sb->cap - sb->len, format, args);
	va_end(args);
	sb->len += (size_t)n;
}

// Cuts an ASCII line to max_len characters.
static void
fit(char *line, size_t max_len)
{
	if (strlen(line) > max_len) {
		line[max_len] = 0;
	}
}

static const char *
plural(uint64_t n, const char *one, const char *many)
{
	return n == 1 ? one : many;
}

static void
cell(table *t, uint32_t row, uint32_t col, uint64_t v)
{
	snprintf(t->cells[row][col], CELL_SZ, "%" PRIu64, v);
}

// Each column as wide as its widest entry, two spaces apart. Numbers are
// right-aligned, and so are the headers above them.
static void
print_table(strbuf *sb, const table *t)
{
	size_t width[MAX_COLS];

	for (uint32_t c = 0; c < t->n_cols; c++) {
		width[c] = strlen(t->head[c]);

		for (uint32_t r = 0; r < t->n_rows; r++) {
			size_t w = strlen(t->cells[r][c]);

			width[c] = w > width[c] ? w : width[c];
		}
	}

	for (uint32_t r = 0; r <= t->n_rows; r++) {
		for (uint32_t c = 0; c < t->n_cols; c++) {
			const char *s = r == 0 ? t->head[c] : t->cells[r - 1][c];
			bool left = t->label_col && c == 0;

			sb_printf(sb, "%s%*s", c == 0 ? "" : "  ",
					left ? -(int)width[c] : (int)width[c], s);
		}

		sb_printf(sb, "\n");
	}
}

static void
cdt_table(strbuf *sb, const run_summary *s)
{
	table t = { .label_col = true };
	const cdt_stats *cdts[] = { &s->lists, &s->maps };
	const char *names[] = { "Lists", "Maps" };
	uint32_t c = 0;

	t.head[c++] = "CDT";
	t.head[c++] = "Total";
	t.head[c++] = "Unfixable";
	t.head[c++] = "Need fix";
	t.head[c++] = "Fixed";
	t.head[c++] = "Fix failed";
	t.head[c++] = "Fix skipped";
	t.head[c++] = "Order";
	t.head[c++] = "Padding";
	t.head[c++] = "Has duplicate keys";
	t.head[c++] = "Has non-storage";

	if (s->check_map_keys) {
		t.head[c++] = "Invalid Keys";
	}

	t.head[c++] = "Corrupted";
	t.n_cols = c;
	t.n_rows = 2;

	for (uint32_t r = 0; r < 2; r++) {
		const cdt_stats *st = cdts[r];

		c = 0;
		snprintf(t.cells[r][c++], CELL_SZ, "%s", names[r]);
		cell(&t, r, c++, st->count);
		cell(&t, r, c++, st->cannot_fix);
		cell(&t, r, c++, st->need_fix);
		cell(&t, r, c++, st->fixed);
		cell(&t, r, c++, st->nf_failed);
		cell(&t, r, c++, st->fix_skipped);
		cell(&t, r, c++, st->nf_order);
		cell(&t, r, c++, st->nf_padding);

		// Only maps have duplicate keys.
		if (st == &s->maps) {
			cell(&t, r, c++, st->cf_dupkey);
		}
		else {
			snprintf(t.cells[r][c++], CELL_SZ, "-");
		}

		cell(&t, r, c++, st->cf_nonstorage);

		if (s->check_map_keys) {
			cell(&t, r, c++, st->cf_invalidkey);
		}

		cell(&t, r, c++, st->cf_corrupt);
	}

	print_table(sb, &t);
}

static void
vector_section(strbuf *sb, const run_summary *s)
{
	const vector_stats *vs = &s->vectors;
	table t = { .n_cols = 8, .n_rows = 1, .head = { "Vector bins", "Valid",
			"Malformed", "Fixed", "Fix failed", "List/Map bins with vector bytes",
			"Fixed", "Fix failed" } };

	cell(&t, 0, 0, vs->bins);
	cell(&t, 0, 1, vs->results[VECTOR_OK]);
	cell(&t, 0, 2, vector_stats_malformed(vs));
	cell(&t, 0, 3, vs->fixed);
	cell(&t, 0, 4, vs->fix_failed);
	cell(&t, 0, 5, vs->cdt_bins);
	cell(&t, 0, 6, vs->cdt_fixed);
	cell(&t, 0, 7, vs->cdt_fix_failed);

	sb_printf(sb, "\nVector mode: %s\n", s->vector_fix ? "fix" : "validate");
	print_table(sb, &t);
	sb_printf(sb, "Malformed: ");

	for (int r = VECTOR_OK + 1; r < VECTOR_N_RESULTS; r++) {
		sb_printf(sb, "%s%s %" PRIu64, r == VECTOR_OK + 1 ? "" : ", ",
				vector_result_str((vector_result)r), vs->results[r]);
	}

	sb_printf(sb, "\n");

	if (s->cdt_fix) {
		sb_printf(sb, "List fixes skipped for vector findings: %" PRIu64 "\n",
				s->list_fixes_skipped_vector);
	}
}

static void
lang_section(strbuf *sb, const run_summary *s)
{
	const lang_stats *ls = &s->langs;
	table t = { .n_cols = 6, .n_rows = 1, .head = { "Language blob bins",
			"Fixed", "Fix failed", "List/Map bins with language blobs", "Fixed",
			"Fix failed" } };

	cell(&t, 0, 0, ls->bins);
	cell(&t, 0, 1, ls->fixed);
	cell(&t, 0, 2, ls->fix_failed);
	cell(&t, 0, 3, ls->cdt_bins);
	cell(&t, 0, 4, ls->cdt_fixed);
	cell(&t, 0, 5, ls->cdt_fix_failed);

	sb_printf(sb, "\nLanguage blob mode: %s\n", s->lang_fix ? "fix" : "validate");
	print_table(sb, &t);
	sb_printf(sb, "Language blob bins: ");

	for (int l = 0; l < N_LANGS; l++) {
		sb_printf(sb, "%s%s %" PRIu64, l == 0 ? "" : ", ",
				lang_blob_str((lang_blob)l), ls->results[l]);
	}

	sb_printf(sb, "\n");
}
