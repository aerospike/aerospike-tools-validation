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

// A config file set a key that asvalidation 3.0 removed. That stops the run
// even from an include directory, which skips files with other errors.
static bool removed_key = false;

//=========================================================
// Forward Declarations.
//

static bool config_str(toml_table_t *curtab, const char *name, void *ptr);
static bool config_int(toml_table_t *curtab, const char *name, int64_t min, int64_t max, int64_t *val);
static bool config_bool(toml_table_t *curtab, const char *name, void *ptr);
static bool config_parse_file(const char *fname, toml_table_t **tab, char errbuf[]);


static bool config_backup_cluster(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);
static bool config_backup(toml_table_t *conftab, backup_config *c, const char *instance, char errbuf[]);

static bool config_include(toml_table_t *conftab, void *c, const char *instance, int level);
static bool config_from_dir(void *c, const char *instance, char *dirname, int level);

static bool password_env(const char *var, const char *what, char **ptr);
static bool password_file(const char *path, const char *what, char **ptr);

//=========================================================
// Public API.
//

bool
config_from_file(void *c, const char *instance, const char *fname, int level)
{
	bool status = true;
	//fprintf(stderr, "Load file %d:%s\n", level, fname);
	toml_table_t *conftab = NULL;

	char errbuf[ERR_BUF_SIZE] = {""};
	if (! config_parse_file((char*)fname, &conftab, errbuf)) {
		status = false;
	}
	else if (! conftab) {
		status = true;
	}
	else {
		if (! config_backup_cluster(conftab, (backup_config*) c, instance,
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
			fprintf(stderr, "Error in config file [%d:%s]: %s\n", level, fname,
					errbuf);
		} else {
			fprintf(stderr, "Error in config file [%d:%s]\n", level, fname);
		}
	}
	return status;
}

bool
config_from_files(void *c, const char *instance, const char *cmd_config_fname)
{
	// Load /etc/aerospike/astools.conf
	if (! config_from_file(c, instance, "/etc/aerospike/astools.conf", 0)) {
		return false;
	}

	// Load $HOME/.aerospike/astools.conf
	const char *home = getenv("HOME");

	if (home != NULL && home[0] != 0) {
		char user_config_fname[PATH_MAX];
		int len = snprintf(user_config_fname, sizeof(user_config_fname), "%s/%s",
				home, BACKUP_CONFIG_FILE);

		if (len < 0 || (size_t)len >= sizeof(user_config_fname)) {
			fprintf(stderr, "HOME is too long\n");
			return false;
		}

		if (! config_from_file(c, instance, user_config_fname, 0)) {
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

bool
read_password(char *value, const char *what, char **ptr)
{
	if (strncmp(value, "env:", 4) == 0) {
		return password_env(value + 4, what, ptr);
	}

	if (strncmp(value, "file:", 5) == 0) {
		return password_file(value + 5, what, ptr);
	}

	*ptr = value;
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

static bool
config_from_dir(void *c, const char *instance, char *dirname, int level)
{
	DIR *dp;
	struct dirent *entry;

	if ((dp = opendir(dirname)) == NULL) {
		fprintf(stderr, "Failed to open directory %s\n", dirname);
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
			fprintf(stderr, "Failed to read %s\n", path);
			continue;
		}

		if (S_ISDIR(statbuf.st_mode)) {
			if (! config_from_dir(c, instance, path, level)) {
				if (removed_key) {
					closedir(dp);
					return false;
				}

				// ignore file loading error inside include directory
				fprintf(stderr, "Skipped .....\n");
			}

		} else if (S_ISREG(statbuf.st_mode)) {
			if (! config_from_file(c, instance, path, level)) {
				if (removed_key) {
					closedir(dp);
					return false;
				}

				// ignore file loading error inside include directory
				fprintf(stderr, "Skipped .....\n");
			}
		}
	}

	closedir(dp);
	return true;
}

static bool
config_include(toml_table_t *conftab, void *c, const char *instance, int level)
{
	if (level > 3) {
		fprintf(stderr, "include max recursion level %d", level);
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
				if (! config_from_file(c, instance, fname, level + 1)) {
					free(fname);
					return false;
				}
				free(fname);
			}

		} else if (! strcasecmp("directory", name)) {
			char *dirname;
			status = config_str(curtab, name, (void*)&dirname);
			if (status) {
				if (! config_from_dir(c, instance, dirname, level + 1)) {
					free(dirname);
					return false;
				}
				free(dirname);
			}

		} else {
			fprintf(stderr, "Unknown parameter `%s` in `include` section.\n", name);
			return false;
		}

		if (! status) {
			fprintf(stderr, "Invalid parameter value for `%s` in `include` section.\n",
					name);
			return false;
		}
	}
	return true;
}

static bool
config_parse_file(const char *fname, toml_table_t **tab, char errbuf[])
{
	FILE *fp = fopen(fname, "r");

	if (! fp) {
		// it ok if file is not found
		return true;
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
			removed_key = true;
			return false;

		} else if (! strcasecmp("directory", name) ||
				! strcasecmp("file-limit", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Write the output to one file with "
					"`output-file`.", name, asbackup);
			removed_key = true;
			return false;

		} else if (! strcasecmp("bandwidth", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. Limit the scan with `records-per-second`.",
					name, asbackup);
			removed_key = true;
			return false;

		} else if (! strcasecmp("compact", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0. The report holds bin values only with "
					"--include-bin-data, which base64-encodes them.",
					name, asbackup);
			removed_key = true;
			return false;

		} else if (! strcasecmp("no-bins", name)) {
			snprintf(errbuf, ERR_BUF_SIZE, "`%s` in `%s` section was removed in "
					"asvalidation 3.0, because a scan without bins checks nothing.",
					name, asbackup);
			removed_key = true;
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

static bool
password_env(const char *var, const char *what, char **ptr)
{
	char *pw = getenv(var);

	if (pw == NULL) {
		err("missing %s environment variable %s", what, var);
		return false;
	}

	if (pw[0] == 0) {
		err("empty %s environment variable %s", what, var);
		return false;
	}

	*ptr = strdup(pw);
	return true;
}

static bool
password_file(const char *path, const char *what, char **ptr)
{
	FILE *fh = fopen(path, "r");

	if (fh == NULL) {
		err_code("error while opening %s file %s", what, path);
		return false;
	}

	char pw[5000];
	char *res = fgets(pw, sizeof(pw), fh);

	fclose(fh);

	if (res == NULL) {
		err("error while reading %s file %s", what, path);
		return false;
	}

	int32_t pw_len;

	for (pw_len = 0; pw[pw_len] != 0; pw_len++) {
		if (pw[pw_len] == '\n' || pw[pw_len] == '\r') {
			break;
		}
	}

	if (pw_len == sizeof(pw) - 1) {
		err("%s in file %s too long", what, path);
		return false;
	}

	pw[pw_len] = 0;

	if (pw_len == 0) {
		err("empty %s file %s", what, path);
		return false;
	}

	*ptr = strdup(pw);
	return true;
}
