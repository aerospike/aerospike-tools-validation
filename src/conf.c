/*
 * Copyright 2015-2026 Aerospike, Inc.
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

#include <ctype.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <getopt.h>
#include <string.h>
#include <dirent.h>
#include <limits.h>
#include <sys/stat.h>

#include "toml.h"

#include <backup.h>
#include <utils.h>
#include <conf.h>


//==========================================================
// Typedefs & constants.
//
#define BACKUP_CONFIG_FILE ".aerospike/astools.conf"
#define ERR_BUF_SIZE 1024

//=========================================================
// Inline and Macros.
//

#ifndef MAX
#define MAX(a,b) ((a) > (b) ? (a) : (b))
#endif


//=========================================================
// Globals.
//
// A file in an include directory had an error, which stops the run, as a named
// file's does. Only a file there that can't be read, or isn't a regular file,
// and a directory in it that can't be opened, are skipped.
static bool stop_run = false;

// How a config file came to be read, which decides what happens when it can't
// be read: a default file that isn't there is passed over, one that's there but
// can't be read is skipped, as is a file in an include directory that can't be
// read, and a named file must be read.
typedef enum {
	CONF_NAMED,
	CONF_DEFAULT,
	CONF_IN_DIR
} conf_kind;

//=========================================================
// Forward Declarations.
//

static bool config_str(toml_table_t *curtab, const char *name, void *ptr);
static bool config_int(toml_table_t *curtab, const char *name, int64_t min, int64_t max, int64_t *val);
static bool config_bool(toml_table_t *curtab, const char *name, void *ptr);
static bool config_parse_file(const char *fname, toml_table_t **tab, conf_kind kind, bool *passed_over, char errbuf[]);
static bool load_file(void *c, const char *instance, const char *fname, int level, conf_kind kind);
static void note_skipped(void *c, const char *path);


static bool config_backup_cluster(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);
static bool config_backup(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);

static bool config_include(toml_table_t *conftab, void *c, const char *instance, int level);
static bool config_from_dir(void *c, const char *instance, char *dirname, int level, as_vector *loaded_ids);
static void say(const char *format, ...) __attribute__((format(printf, 1, 2)));
static void walk_done(void);

static bool config_secret_agent(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);

//=========================================================
// Public API.
//

bool
config_from_file(void *c, const char *instance, const char *fname, int level)
{
	bool ok = load_file(c, instance, fname, level, CONF_NAMED);

	walk_done();
	return ok;
}

static bool
load_file(void *c, const char *instance, const char *fname, int level,
		conf_kind kind)
{
	bool status = true;
	toml_table_t *conftab = NULL;

	char errbuf[ERR_BUF_SIZE] = {""};
	bool passed_over = false;

	if (! config_parse_file(fname, &conftab, kind, &passed_over, errbuf)) {
		status = false;
	}
	else if (! conftab) {
		// A default file passed over may hold the agent's settings, as a
		// file skipped in an include directory may.
		if (passed_over) {
			note_skipped(c, fname);
		}

		status = true;
	}
	else {
		if (! config_secret_agent(conftab, (backup_config*) c, instance,
				errbuf)) {
			status = false;
		} else if (! config_backup_cluster(conftab, (backup_config*) c, instance,
				errbuf)) {
			status = false;
		} else if (! config_backup(conftab, (backup_config*)c, instance,
				errbuf)) {
			status = false;
		} else if (! config_include(conftab, c, instance, level)) {
			status = false;
		}
	}

	toml_free(conftab);

	if (! status) {
		if (errbuf[0] != '\0') {
			say("Error in config file [%d:%s]: %s\n", level, fname,
					errbuf);
		} else {
			say("Error in config file [%d:%s]\n", level, fname);
		}
	}
	return status;
}

static bool
load_files(void *c, const char *instance, const char *cmd_config_fname);

bool
config_from_files(void *c, const char *instance, const char *cmd_config_fname)
{
	bool ok = load_files(c, instance, cmd_config_fname);

	walk_done();
	return ok;
}

static bool
load_files(void *c, const char *instance, const char *cmd_config_fname)
{
	// Load /etc/aerospike/astools.conf
	if (! load_file(c, instance, "/etc/aerospike/astools.conf", 0, CONF_DEFAULT)) {
		return false;
	}

	// Load $HOME/.aerospike/astools.conf
	const char *home = getenv("HOME");

	if (home != NULL && home[0] != 0) {
		char user_config_fname[PATH_MAX];
		int len = snprintf(user_config_fname, sizeof(user_config_fname), "%s/%s",
				home, BACKUP_CONFIG_FILE);

		if (len < 0 || (size_t)len >= sizeof(user_config_fname)) {
			say("HOME is too long\n");
			return false;
		}

		if (! load_file(c, instance, user_config_fname, 0, CONF_DEFAULT)) {
			return false;
		}
	}

	// Load user passed conf file
	if (cmd_config_fname) {
		if (! load_file(c, instance, cmd_config_fname, 0, CONF_NAMED)) {
			return false;
		}
	}
	return true;
}

//=========================================================
// Local API.
//

static bool
config_str(toml_table_t *curtab, const char *name, void *ptr)
{
	const char *value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	char *sval;
	if (0 == toml_rtos(value, &sval)) {
		*((char**)ptr) = sval;
		return true;
	}
	return false;
}

// Fails if the value isn't an integer from min to max.
static bool
config_int(toml_table_t *curtab, const char *name, int64_t min, int64_t max,
		int64_t *val)
{
	const char *value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	int64_t ival;
	if (0 == toml_rtoi(value, &ival) && ival >= min && ival <= max) {
		*val = ival;
		return true;
	}
	return false;
}

static bool
config_bool(toml_table_t *curtab, const char *name, void *ptr)
{
	const char *value = toml_raw_in(curtab, name);
	if (! value) {
		return false;
	}

	int bval;
	if (0 == toml_rtob(value, &bval)) {
		*((bool*)ptr) = bval ? true : false;
		return true;
	}
	return false;
}

// The text of a string or an integer, which the caller frees, or NULL.
static char *
config_text(toml_table_t *curtab, const char *name)
{
	char *str;

	if (config_str(curtab, name, &str)) {
		return str;
	}

	int64_t n;

	if (! config_int(curtab, name, INT64_MIN, INT64_MAX, &n)) {
		return NULL;
	}

	char buf[24];

	snprintf(buf, sizeof(buf), "%" PRId64, n);
	return strdup(buf);
}

// Reads [secret-agent], or [secret-agent_INSTANCE] instead if there is one.
static bool
config_secret_agent(toml_table_t *conftab, backup_config *c,
		const char *instance, char errbuf[])
{
	char section[256] = "secret-agent";
	toml_table_t *curtab = toml_table_in(conftab, section);

	if (instance) {
		char name[256];

		snprintf(name, sizeof(name), "secret-agent_%s", instance);

		if (toml_table_in(conftab, name)) {
			curtab = toml_table_in(conftab, name);
			strcpy(section, name);
		}
	}

	if (! curtab) {
		return true;
	}

	// sa-cafile is how the C asbackup spells sa-ca-file, which beats it.
	static const char *const names[] = {
		"sa-address", "sa-port", "sa-timeout", "sa-ca-file", "sa-cafile"
	};
	enum { SA_ADDRESS, SA_PORT, SA_TIMEOUT, SA_CA_FILE, SA_CAFILE, N_NAMES };
	char *values[N_NAMES] = { NULL };
	const char *bad = NULL;
	const char *name;

	for (int i = 0; bad == NULL && (name = toml_key_in(curtab, i)) != NULL; i++) {
		int k = 0;

		while (k < N_NAMES && strcasecmp(names[k], name) != 0) {
			k++;
		}

		if (k == N_NAMES) {
			snprintf(errbuf, ERR_BUF_SIZE, "Unknown parameter `%s` in `%s` section.",
					name, section);
			goto done;
		}

		free(values[k]);
		values[k] = NULL;

		// The port and timeout may be numbers; the others are strings.
		if (k == SA_PORT || k == SA_TIMEOUT) {
			values[k] = config_text(curtab, name);
		}
		else {
			config_str(curtab, name, &values[k]);
		}

		if (values[k] == NULL) {
			bad = names[k];
		}
	}

	if (bad == NULL) {
		bad = sa_config_set_address(&c->sa, values[SA_ADDRESS], values[SA_PORT]);
	}

	if (bad == NULL && values[SA_TIMEOUT] != NULL &&
			! sa_config_set_timeout(&c->sa, values[SA_TIMEOUT])) {
		bad = names[SA_TIMEOUT];
	}

	// sa-cafile counts only without sa-ca-file.
	int ca = values[SA_CA_FILE] != NULL ? SA_CA_FILE : SA_CAFILE;

	if (bad == NULL && values[ca] != NULL &&
			! sa_config_set_ca_file(&c->sa, values[ca])) {
		bad = names[ca];
	}

	if (bad != NULL) {
		snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` "
				"section. It must be %s.", bad, section, sa_config_expected(bad));
	}

done:
	for (int k = 0; k < N_NAMES; k++) {
		free(values[k]);
	}

	return errbuf[0] == 0;
}

static bool
config_backup_cluster(toml_table_t *conftab, backup_config *c, const char *instance,
		char errbuf[])
{
	// Defaults to "cluster" section in case present.
	toml_table_t *curtab = toml_table_in(conftab, "cluster");

	char cluster[256] = {"cluster"};
	if (instance) {
		snprintf(cluster, 255, "cluster_%s", instance);
		// No override for cluster section.
		curtab = toml_table_in(conftab, cluster);
	}

	if (! curtab) {
		return true;
	}

	const char *name;

	for (int i = 0; 0 != (name = toml_key_in(curtab, i)); i++) {

		bool status;
		int64_t i_val;

		if (! strcasecmp("host", name)) {
			status = config_str(curtab, name, (void*)&c->host);
		
		} else if (! strcasecmp("services-alternate",  name)) {
			status = config_bool(curtab, name,
					(void*)&c->use_services_alternate);

		} else if (! strcasecmp("port", name)) {
			status = config_int(curtab, name, 1, 65535, &i_val);
			if (status) {
				c->port = (int32_t)i_val;
			}

		} else if (! strcasecmp("user", name)) {
			status = config_str(curtab, name, (void*)&c->user);

		} else if (! strcasecmp("password", name)) {
			status = config_str(curtab, name, (void*)&c->password);
		
		} else if (! strcasecmp("auth", name)) {
			status = config_str(curtab, name, &c->auth_mode);

		} else if (! strcasecmp("tls-enable", name)) {
			status = config_bool(curtab, name, (void*)&c->tls.enable);

		} else if (! strcasecmp("tls-protocols", name)) {
			status = config_str(curtab, name, (void*)&c->tls.protocols);

		} else if (! strcasecmp("tls-cipher-suite", name)) {
			status = config_str(curtab, name, (void*)&c->tls.cipher_suite);

		} else if (! strcasecmp("tls-crl-check", name)) {
			status = config_bool(curtab, name, (void*)&c->tls.crl_check);

		} else if (! strcasecmp("tls-crl-check-all", name)) {
			status = config_bool(curtab, name, (void*)&c->tls.crl_check_all);

		} else if (! strcasecmp("tls-keyfile", name)) {
			status = config_str(curtab, name, (void*)&c->tls.keyfile);

		} else if (! strcasecmp("tls-keyfile-password", name)) {
			status = config_str(curtab, name, (void*)&c->tls.keyfile_pw);

		} else if (! strcasecmp("tls-cafile", name)) {
			status = config_str(curtab, name, (void*)&c->tls.cafile);

		} else if (! strcasecmp("tls-capath", name)) {
			status = config_str(curtab, name, (void*)&c->tls.capath);

		} else if (! strcasecmp("tls-certfile", name)) {
			status = config_str(curtab, name, (void*)&c->tls.certfile);

		} else if (! strcasecmp("tls-cert-blacklist", name)) {
			status = config_str(curtab, name, (void*)&c->tls.cert_blacklist);

		} else if (! strcasecmp("tls-name", name)) {
			status = config_str(curtab, name, (void*)&c->tls_name);

		} else if (! strcasecmp("tls-log-session-info", name)) {
			status = config_bool(curtab, name, (void*)&c->tls.log_session_info);

		} else {
			snprintf(errbuf, ERR_BUF_SIZE, "Unknown parameter `%s` in `%s` section.", name,
					cluster);
			return false;
		}

		if (! status) {
			snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` section.",
					name, cluster);
			return false;
		}
	}
	return true;
}

// A file loaded by an include directory's walk.
typedef struct file_id_s {
	dev_t dev;
	ino_t ino;
} file_id;

// The files and directories the include directories' walks have read in
// this run: config_from_file() and config_from_files() free it.
static as_vector g_walked;
static bool g_walk_init = false;

// How many of them are files, and how many directories.
static uint32_t g_walked_files = 0;
static uint32_t g_walked_dirs = 0;

static void
walk_done(void)
{
	if (g_walk_init) {
		as_vector_destroy(&g_walked);
		g_walk_init = false;
		g_walked_files = 0;
		g_walked_dirs = 0;
	}
}

// Whether the walk already loaded the file 'st' describes, which it then
// remembers.
static bool
loaded_before(as_vector *loaded_ids, const struct stat *st)
{
	for (uint32_t i = 0; i < loaded_ids->size; i++) {
		const file_id *id = as_vector_get(loaded_ids, i);

		if (id->dev == st->st_dev && id->ino == st->st_ino) {
			return true;
		}
	}

	file_id id = { .dev = st->st_dev, .ino = st->st_ino };

	as_vector_append(loaded_ids, &id);
	return false;
}

// A name in an include directory that an editor or a package manager leaves,
// which isn't read, nor counted as a skip, as in aql. Vim's swap file
// (".tls.conf.swp", then ".swo", ...) has the edited file's mode, and would stop
// the run while the file is open. A backup ("tls.conf~") or a package's copy
// ("tls.conf.rpmsave") sorts after its file, so its old settings won. Emacs
// leaves ".#tls.conf" and "#tls.conf#". Any other hidden name, such as
// Kubernetes' "..data", is read.
static bool
config_leftover(const char *name)
{
	static const char *const suffixes[] = {
		"~", ".rpmsave", ".rpmnew", ".rpmorig", ".dpkg-old", ".dpkg-new",
		".dpkg-dist"
	};

	size_t len = strlen(name);

	// Vim: a hidden name ending in ".sw" and a letter.
	if (name[0] == '.' && len > 4 && strncmp(name + len - 4, ".sw", 3) == 0 &&
			isalpha((unsigned char)name[len - 1])) {
		return true;
	}

	// Emacs: a lock file and an auto-save file.
	if (strncmp(name, ".#", 2) == 0 ||
			(len >= 2 && name[0] == '#' && name[len - 1] == '#')) {
		return true;
	}

	for (size_t i = 0; i < sizeof(suffixes) / sizeof(suffixes[0]); i++) {
		size_t slen = strlen(suffixes[i]);

		if (len >= slen && strcmp(name + len - slen, suffixes[i]) == 0) {
			return true;
		}
	}

	return false;
}

// The most files the include directories' walks read in a run, the most
// directories, and the most entries one directory there may hold. A link to "/"
// would walk the whole file system.
#define CONF_FILES_MAX 1000

// Counts one more file or directory in the walk. Past CONF_FILES_MAX of them,
// logs the error and stops the walk.
static bool
too_many(uint32_t *count, const char *what)
{
	if (++*count <= CONF_FILES_MAX) {
		return false;
	}

	say("Error: more than %d config %s, through an include directory\n",
			CONF_FILES_MAX, what);
	stop_run = true;
	return true;
}

// An entry of an include directory, with what lstat() said of it.
typedef struct dir_entry_s {
	char *path;
	const char *name; // in path
	struct stat st; // of what a link points to
	int err; // from lstat(), or stat() through a link; 0 if both worked
} dir_entry;

// Compares two entries as asadm and aql sort the files they read, by their
// paths, byte by byte: a directory compares as its name and a "/", so the files
// in it sort where their paths do ("a.conf" before "a/x.conf"). Names in a
// directory differ and hold no "/", so two entries never compare equal.
static int
dir_entry_cmp(const void *a, const void *b)
{
	const dir_entry *x = a;
	const dir_entry *y = b;
	const unsigned char *p = (const unsigned char *)x->name;
	const unsigned char *q = (const unsigned char *)y->name;

	while (*p != 0 && *p == *q) {
		p++;
		q++;
	}

	int cx = *p != 0 ? *p : (x->err == 0 && S_ISDIR(x->st.st_mode) ? '/' : 0);
	int cy = *q != 0 ? *q : (y->err == 0 && S_ISDIR(y->st.st_mode) ? '/' : 0);

	return (cx > cy) - (cx < cy);
}

static void
dir_entries_free(dir_entry *entries, uint32_t count)
{
	for (uint32_t i = 0; i < count; i++) {
		cf_free(entries[i].path);
	}

	cf_free(entries);
}

// A device that reads as empty, such as a link a Kubernetes mount uses to turn
// a file off.
static bool
is_dev_null(const struct stat *st)
{
	struct stat null_st;

	return S_ISCHR(st->st_mode) && stat("/dev/null", &null_st) == 0 &&
			st->st_rdev == null_st.st_rdev;
}

static void
dir_skip(void *c, const char *path, const char *reason)
{
	say("Skipped config file %s: %s\n", path, reason);
	note_skipped(c, path);
}

// Reads the files of an include directory, and of the directories in it, in the
// order of their paths, sorted byte by byte as asadm and aql read them, so the
// last file to set a key is the same on every machine. readdir()'s order is the
// file system's: "90-local.conf" came before "10-defaults.conf" on APFS, so the
// defaults won. A file with an error stops the run, as a named file's does. A
// file that can't be read, or isn't a regular file, and a directory in it that
// can't be opened, are skipped, and noted, so that a "secrets:" password isn't
// fetched without the agent settings it may hold, and --fail-on-skipped can stop
// the run. A file reached twice in the walk
// is loaded once: a Kubernetes ConfigMap or Secret volume holds each file in a
// dated directory and as a link to it. A link to a directory is followed too,
// as in aql, and each directory is read once, so a loop of links ends.
static bool
config_from_dir(void *c, const char *instance, char *dirname, int level,
		as_vector *loaded_ids)
{
	DIR *dp;
	struct dirent *entry;

	if ((dp = opendir(dirname)) == NULL) {
		say("Failed to open directory %s: %s\n", dirname,
				strerror(errno));
		return false;
	}

	struct stat dir_st;

	if (fstat(dirfd(dp), &dir_st) != 0) {
		say("Failed to read directory %s: %s\n", dirname, strerror(errno));
		closedir(dp);
		return false;
	}

	// Read already in this walk, through another link to it.
	if (loaded_before(loaded_ids, &dir_st)) {
		closedir(dp);
		return true;
	}

	if (too_many(&g_walked_dirs, "directories")) {
		closedir(dp);
		return false;
	}

	dir_entry *entries = NULL;
	uint32_t count = 0;
	uint32_t cap = 0;
	size_t dir_len = strlen(dirname);

	// readdir() returns NULL at the end and on an error, which only errno
	// tells apart.
	while ((errno = 0, (entry = readdir(dp)) != NULL)) {
		if (strcmp(".", entry->d_name) == 0 ||
				strcmp("..", entry->d_name) == 0 ||
				config_leftover(entry->d_name)) {
			continue;
		}

		if (count == CONF_FILES_MAX) {
			closedir(dp);
			say("Error: more than %d entries in config directory %s\n",
					CONF_FILES_MAX, dirname);
			dir_entries_free(entries, count);
			stop_run = true;
			return false;
		}

		if (count == cap) {
			uint32_t new_cap = cap != 0 ? cap * 2 : 16;
			dir_entry *grown = cf_realloc(entries,
					new_cap * sizeof(dir_entry));

			if (grown == NULL) {
				closedir(dp);
				say("Failed to read directory %s: out of memory\n", dirname);
				dir_entries_free(entries, count);
				stop_run = true;
				return false;
			}

			entries = grown;
			cap = new_cap;
		}

		size_t len = dir_len + 1 + strlen(entry->d_name) + 1;
		dir_entry *e = &entries[count++];

		e->path = safe_malloc(len);
		snprintf(e->path, len, "%s/%s", dirname, entry->d_name);
		e->name = e->path + dir_len + 1;
		e->err = 0;

		// A link is followed here, before the sort, so a link to a directory
		// sorts as a directory does, as in aql.
		if (lstat(e->path, &e->st) != 0 ||
				(S_ISLNK(e->st.st_mode) && stat(e->path, &e->st) != 0)) {
			e->err = errno;
		}
	}

	int read_err = errno;

	closedir(dp);

	// None of its files is read, rather than those before the error.
	if (read_err != 0) {
		say("Failed to read directory %s: %s\n", dirname, strerror(read_err));
		dir_entries_free(entries, count);
		return false;
	}

	if (count != 0) {
		qsort(entries, count, sizeof(dir_entry), dir_entry_cmp);
	}

	for (uint32_t i = 0; i < count; i++) {
		const char *path = entries[i].path;
		struct stat st = entries[i].st;

		if (entries[i].err != 0) {
			dir_skip(c, path, strerror(entries[i].err));
			continue;
		}

		// A link was followed when the directory was read, to a file or to a
		// directory, as in aql. A Kubernetes ConfigMap mounts its files as
		// links, and its "..data" as a link to a dated directory.
		if (S_ISDIR(st.st_mode)) {
			if (! config_from_dir(c, instance, (char *)path, level,
					loaded_ids)) {
				if (stop_run) {
					dir_entries_free(entries, count);
					return false;
				}

				// A directory in it that can't be opened or read.
				say("Skipped config file %s\n", path);
				note_skipped(c, path);
			}
		}
		else if (S_ISREG(st.st_mode)) {
			if (! loaded_before(loaded_ids, &st) &&
					(too_many(&g_walked_files, "files") ||
					! load_file(c, instance, path, level, CONF_IN_DIR))) {
				stop_run = true;
				dir_entries_free(entries, count);
				return false;
			}
		}
		else if (! is_dev_null(&st)) {
			// A FIFO, socket or device isn't read, and may have been meant to
			// hold settings.
			dir_skip(c, path, "not a regular file");
		}
	}

	dir_entries_free(entries, count);
	return true;
}

static void
say(const char *format, ...)
{
	va_list args;

	va_start(args, format);
	vfprintf(stderr, format, args);
	va_end(args);
}

static void
note_skipped(void *c, const char *path)
{
	sa_config_note_skipped(&((backup_config *)c)->sa, path);
}

static bool
config_include(toml_table_t *conftab, void *c, const char *instance, int level)
{
	if (level > 3) {
		say("include max recursion level %d\n", level);
		return false;
	}

	// Get include section
	toml_table_t *curtab = toml_table_in(conftab, "include");
	if (! curtab) {
		return true;
	}

	const char *name;
	for (int i = 0; 0 != (name = toml_key_in(curtab, i)); i++) {

		bool status;

		if (! strcasecmp("file", name)) {
			char *fname;
			status = config_str(curtab, name, (void*)&fname);

			if (status) {
				if (! load_file(c, instance, fname, level + 1, CONF_NAMED)) {
					free(fname);
					return false;
				}
				free(fname);
			}

		} else if (! strcasecmp("directory", name)) {
			char *dirname;
			status = config_str(curtab, name, (void*)&dirname);
			if (status) {
				// One list for the whole run, as in aql, so a directory an
				// include reaches again, as from a file in it, is read once.
				if (! g_walk_init) {
					as_vector_init(&g_walked, sizeof(file_id), 16);
					g_walk_init = true;
				}

				bool ok = config_from_dir(c, instance, dirname, level + 1,
						&g_walked);

				free(dirname);

				if (! ok) {
					return false;
				}
			}

		} else {
			say("Unknown parameter `%s` in `include` section.\n", name);
			return false;
		}

		if (! status) {
			say("Invalid parameter value for `%s` in `include` section.\n",
					name);
			return false;
		}
	}
	return true;
}

// '*passed_over' is set for a default file that's there but can't be read, and
// for a file in an include directory that can't be read: both are skips.
static bool
config_parse_file(const char *fname, toml_table_t **tab, conf_kind kind,
		bool *passed_over, char errbuf[])
{
	FILE *fp = fopen(fname, "r");

	if (! fp) {
		// No such file, or a part of its path isn't a directory, so it can't
		// be there.
		if (kind == CONF_DEFAULT && (errno == ENOENT || errno == ENOTDIR)) {
			return true;
		}

		// As in aql, a default file that's there but can't be read is passed
		// over, as a file in an include directory that can't be read is. One
		// that was named must be read.
		if (kind == CONF_DEFAULT) {
			say("Warning: cannot read config file %s: %s\n", fname,
					strerror(errno));
			*passed_over = true;
			return true;
		}

		if (kind == CONF_IN_DIR) {
			say("Skipped config file %s: %s\n", fname, strerror(errno));
			*passed_over = true;
			return true;
		}

		snprintf(errbuf, ERR_BUF_SIZE, "Cannot read the file: %s.",
				strerror(errno));
		return false;
	}

	*tab = toml_parse_file(fp, errbuf, ERR_BUF_SIZE);
	fclose(fp);

	if (! *tab) {
		return false;
	}

	return true;
}


static bool
config_backup(toml_table_t *conftab, backup_config *c, const char *instance,
		char errbuf[])
{
	// Defaults to the "asvalidation" section.
	toml_table_t *curtab = toml_table_in(conftab, "asvalidation");

	char asbackup[256] = {"asvalidation"};
	if (instance) {
		snprintf(asbackup, 255, "asvalidation_%s", instance);
		// override if it exists otherwise use
		// default section
		if (toml_table_in(conftab, asbackup)) {
			curtab = toml_table_in(conftab, asbackup);
		}
	}

	if (! curtab) {
		return true;
	}

	const char *name;
	const char *value;

	char *s;
	int64_t i_val;

	for (int k = 0; 0 != (name = toml_key_in(curtab, k)); k++) {

		value = toml_raw_in(curtab, name);
		if (!value) {
			continue;
		}
		bool status;

		if (! strcasecmp("namespace", name)) {
			status = config_str(curtab, name, (void*)&s);
			if (status) {
				as_strncpy(c->scan->ns, s, AS_NAMESPACE_MAX_SIZE);
				free(s);
			}

		} else if (! strcasecmp("set", name)) {
			status = config_str(curtab, name, (void*)&s);
			if (status) {
				cf_free(c->set_list);
				c->set_list = s;
			}

		} else if (! strcasecmp("output-file", name)) {
			status = config_str(curtab, name, (void*)&c->output_file);

		} else if (! strcasecmp("records-per-second", name)) {

			status = config_int(curtab, name, 0, UINT32_MAX, &i_val);
			if (status) {
				c->policy->records_per_second = (uint32_t)i_val;
			}

		} else if (! strcasecmp("max-records", name)) {
			status = config_int(curtab, name, 1, INT64_MAX, &i_val);
			if (status) {
				c->max_records = (uint64_t)i_val;
			}

		} else if (! strcasecmp("prefer-racks", name)) {
			status = config_str(curtab, name, (void*)&c->prefer_racks);

		} else if (! strcasecmp("include-bin-data", name)) {
			status = config_bool(curtab, name, (void*)&c->include_bin_data);

		} else if (! strcasecmp("fail-on-skipped", name)) {
			status = config_bool(curtab, name, (void*)&c->fail_on_skipped);

		} else if (! strcasecmp("bin_list", name)) {
			status = config_str(curtab, name, (void*)&c->bin_list);

		} else if (! strcasecmp("parallel", name)) {

			status = config_int(curtab, name, 1, MAX_PARALLEL, &i_val);
			if (status) {
				c->parallel = (int32_t)i_val;
			}

		} else if (! strcasecmp("node-list", name)) {
			status = config_str(curtab, name, (void*)&c->node_list);

		} else if (! strcasecmp("machine", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Redirect standard error to read the JSON "
					"status and summary lines.", name, asbackup);
			return false;

		} else if (! strcasecmp("directory", name) ||
				! strcasecmp("file-limit", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Write the output to one file with "
					"`output-file`.", name, asbackup);
			return false;

		} else if (! strcasecmp("bandwidth", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Limit the scan with `records-per-second`.",
					name, asbackup);
			return false;

		} else if (! strcasecmp("compact", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. The report holds bin values only with "
					"--include-bin-data, which base64-encodes them.",
					name, asbackup);
			return false;

		} else if (! strcasecmp("no-bins", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0, because a scan without bins checks nothing.",
					name, asbackup);
			return false;

		} else {
			snprintf(errbuf, ERR_BUF_SIZE, "Unknown parameter `%s` in `%s` section.",
					name, asbackup);
			return false;
		}

		if (! status) {
			snprintf(errbuf, ERR_BUF_SIZE, "Invalid parameter value for `%s` in `%s` section.",
					name, asbackup);
			return false;
		}
	}
	return true;
}
