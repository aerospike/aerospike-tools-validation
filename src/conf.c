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
char *DEFAULTPASSWORD = "SomeDefaultRandomPassword";

// A config file set a key that asvalidation 3.0 removed, or has a bad
// secret-agent section. Skipping a bad section would fetch a secrets: password
// from the default agent, or without TLS. Either error stops the run, even from
// an include directory, which skips files with other errors.
static bool stop_run = false;

//=========================================================
// Forward Declarations.
//

static bool config_str(toml_table_t *curtab, const char *name, void *ptr);
static bool config_int(toml_table_t *curtab, const char *name, int64_t min, int64_t max, int64_t *val);
static bool config_bool(toml_table_t *curtab, const char *name, void *ptr);
static bool config_parse_file(const char *fname, toml_table_t **tab, bool optional, bool *passed_over, char errbuf[]);
static bool load_file(void *c, const char *instance, const char *fname, int level, bool optional);
static void note_skipped(void *c, const char *path);


static bool config_backup_cluster(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);
static bool config_backup(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);

static bool config_include(toml_table_t *conftab, void *c, const char *instance, int level);
static bool config_from_dir(void *c, const char *instance, char *dirname, int level, as_vector *loaded_ids);
static bool trial_load_file(backup_config *c, const char *instance, const char *fname, int level);
static void say(const char *format, ...) __attribute__((format(printf, 1, 2)));

// Set while a file that already loaded on trial loads for real, which prints
// nothing the trial didn't.
static bool quiet = false;

static bool config_secret_agent(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);

//=========================================================
// Public API.
//

bool
config_from_file(void *c, const char *instance, const char *fname, int level)
{
	return load_file(c, instance, fname, level, false);
}

// 'optional' is for the default files, which needn't exist.
static bool
load_file(void *c, const char *instance, const char *fname, int level,
		bool optional)
{
	bool status = true;
	toml_table_t *conftab = NULL;

	char errbuf[ERR_BUF_SIZE] = {""};
	bool passed_over = false;

	if (! config_parse_file(fname, &conftab, optional, &passed_over, errbuf)) {
		status = false;
	}
	else if (! conftab) {
		// A default file passed over may hold the agent's settings, as a
		// skipped one in an include directory may.
		if (passed_over) {
			note_skipped(c, fname);
		}

		status = true;
	}
	else {
		if (! config_secret_agent(conftab, (backup_config*) c, instance,
				errbuf)) {
			stop_run = true;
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

bool
config_from_files(void *c, const char *instance, const char *cmd_config_fname)
{
	// Load /etc/aerospike/astools.conf
	if (! load_file(c, instance, "/etc/aerospike/astools.conf", 0, true)) {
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

		if (! load_file(c, instance, user_config_fname, 0, true)) {
			return false;
		}
	}

	// Load user passed conf file
	if (cmd_config_fname) {
		if (! config_from_file(c, instance, cmd_config_fname, 0)) {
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

// A file in the directory that can't be read is skipped, and noted, so that a
// "secrets:" password isn't fetched without the agent settings it may hold. A
// file reached twice in the walk is loaded once: a Kubernetes ConfigMap or
// Secret volume holds each file in a dated directory and as a link to it.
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

	while ((entry = readdir(dp)) != NULL) {

		if (strcmp(".", entry->d_name) == 0
				|| strcmp("..", entry->d_name) == 0) {
			continue;
		}

		char path[strlen(dirname) + 1 + strlen(entry->d_name) + 1];
		snprintf(path, sizeof(path), "%s/%s", dirname, entry->d_name);

		struct stat statbuf;

		if (lstat(path, &statbuf) != 0) {
			say("Skipped config file %s: %s\n", path, strerror(errno));
			note_skipped(c, path);
			continue;
		}

		// As in aql and asadm, a link to a file is followed, but not a link to
		// a directory, so a loop of links isn't walked. A Kubernetes ConfigMap
		// mounts its files as links.
		bool link = S_ISLNK(statbuf.st_mode);

		if (link && stat(path, &statbuf) != 0) {
			say("Skipped config file %s: %s\n", path, strerror(errno));
			note_skipped(c, path);
			continue;
		}

		bool loaded = true;

		if (S_ISDIR(statbuf.st_mode) && ! link) {
			loaded = config_from_dir(c, instance, path, level, loaded_ids);
		}
		else if (S_ISREG(statbuf.st_mode) &&
				! loaded_before(loaded_ids, &statbuf)) {
			// A file here is applied only if it loads in full, so one skipped
			// for an error leaves no keys behind.
			loaded = trial_load_file(c, instance, path, level);

			if (loaded) {
				bool was_quiet = quiet;

				quiet = true;
				loaded = load_file(c, instance, path, level, false);
				quiet = was_quiet;
			}
		}

		if (! loaded) {
			if (stop_run) {
				closedir(dp);
				return false;
			}

			// ignore file loading error inside include directory
			say("Skipped config file %s\n", path);
			note_skipped(c, path);
		}
	}

	closedir(dp);
	return true;
}

// Loads a file into a copy of the config, to learn whether it loads in full.
// The copy owns what loading can free or write through: the set list, the
// Secret Agent's settings, and the scan and scan policy. Values a key replaces
// are dropped, as in any load.
static bool
trial_load_file(backup_config *c, const char *instance, const char *fname,
		int level)
{
	backup_config trial = *c;
	as_scan scan = *c->scan;
	as_policy_scan policy = *c->policy;

	trial.scan = &scan;
	trial.policy = &policy;
	trial.set_list = c->set_list != NULL ? safe_strdup(c->set_list) : NULL;
	trial.sa.host = c->sa.host != NULL ? safe_strdup(c->sa.host) : NULL;
	trial.sa.port = c->sa.port != NULL ? safe_strdup(c->sa.port) : NULL;
	trial.sa.ca_file = c->sa.ca_file != NULL ? safe_strdup(c->sa.ca_file) : NULL;
	trial.sa.skipped_file = c->sa.skipped_file != NULL ?
			safe_strdup(c->sa.skipped_file) : NULL;

	bool ok = load_file(&trial, instance, fname, level, false);

	cf_free(trial.set_list);
	sa_config_destroy(&trial.sa);

	return ok;
}

static void
say(const char *format, ...)
{
	if (quiet) {
		return;
	}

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
		say("include max recursion level %d", level);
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
				if (! load_file(c, instance, fname, level + 1, false)) {
					free(fname);
					return false;
				}
				free(fname);
			}

		} else if (! strcasecmp("directory", name)) {
			char *dirname;
			status = config_str(curtab, name, (void*)&dirname);
			if (status) {
				as_vector loaded_ids;

				as_vector_init(&loaded_ids, sizeof(file_id), 16);

				bool ok = config_from_dir(c, instance, dirname, level + 1,
						&loaded_ids);

				as_vector_destroy(&loaded_ids);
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

// '*passed_over' is set for a default file that's there but can't be read.
static bool
config_parse_file(const char *fname, toml_table_t **tab, bool optional,
		bool *passed_over, char errbuf[])
{
	FILE *fp = fopen(fname, "r");

	if (! fp) {
		// No such file, or a part of its path isn't a directory, so it can't
		// be there.
		if (optional && (errno == ENOENT || errno == ENOTDIR)) {
			return true;
		}

		// As in aql, a default file that's there but can't be read is passed
		// over. One that was named must be read.
		if (optional) {
			say("Warning: cannot read config file %s: %s\n", fname,
					strerror(errno));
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
			stop_run = true;
			return false;

		} else if (! strcasecmp("directory", name) ||
				! strcasecmp("file-limit", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Write the output to one file with "
					"`output-file`.", name, asbackup);
			stop_run = true;
			return false;

		} else if (! strcasecmp("bandwidth", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Limit the scan with `records-per-second`.",
					name, asbackup);
			stop_run = true;
			return false;

		} else if (! strcasecmp("compact", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. The report holds bin values only with "
					"--include-bin-data, which base64-encodes them.",
					name, asbackup);
			stop_run = true;
			return false;

		} else if (! strcasecmp("no-bins", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0, because a scan without bins checks nothing.",
					name, asbackup);
			stop_run = true;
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
