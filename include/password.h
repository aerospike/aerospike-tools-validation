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

// Passwords given by where they are: in an environment variable, a file, or
// the Aerospike Secret Agent. All the Aerospike tools take the same forms.

#pragma once

//==========================================================
// Includes.
//

#include <stdbool.h>
#include <stddef.h>

#include <aerospike/as_config.h>


//==========================================================
// Typedefs & constants.
//

// The Secret Agent to fetch "secrets:" passwords from.
typedef struct sa_config_s {
	char *host;
	char *port;
	int timeout_ms;
	char *ca_file; // turns TLS on
	char *skipped_file; // a config file that was skipped, which could set the above
} sa_config;

#define SA_DEFAULT_HOST "127.0.0.1"
#define SA_DEFAULT_PORT "3005"
#define SA_DEFAULT_TIMEOUT_MS 1000

// The longest TLS key password.
#define TLS_KEY_PASSWORD_MAX 1024


//==========================================================
// Public API.
//

void sa_config_init(sa_config *sa);
void sa_config_destroy(sa_config *sa);

// Sets the agent's host and port from one source, the command line or a config
// file. 'address' is "host[:port]" or "[ipv6][:port]", and 'port' beats the
// port in it. Either can be NULL. Returns NULL, or if one is invalid, changes
// nothing and returns its option's name.
const char *sa_config_set_address(sa_config *sa, const char *address,
		const char *port);

// Sets the timeout, an integer from 1 to INT_MAX. Returns false if it isn't.
bool sa_config_set_timeout(sa_config *sa, const char *timeout_ms);

// Sets the CA file. Returns false if the path is empty.
bool sa_config_set_ca_file(sa_config *sa, const char *path);

// Notes a config file that was skipped. Its settings for the agent are unknown,
// so password_find() then refuses to ask the agent. Only the first is kept.
void sa_config_note_skipped(sa_config *sa, const char *path);

// What a valid value of the option is, for an error message.
const char *sa_config_expected(const char *option);

// Finds a password given as:
//
//   env:VAR        the value of an environment variable
//   env-b64:VAR    the same, decoded from base64
//   b64:BASE64     decoded from base64
//   file:PATH      the file's contents without one line end at the end, or with
//                  'first_line', only its first line
//   secrets:[RESOURCE:]KEY   fetched from the Secret Agent 'sa'
//
// or else as it is. What's found isn't looked at for another form. A password
// longer than max_len is an error. 'what' names the password in errors, which
// name where it comes from, never its value.
//
// Returns the password, which the caller frees with password_free(), or NULL
// with the error logged. The C client keeps copies of what it's given, which
// this can't wipe.
char *password_find(const char *value, const char *what, size_t max_len,
		bool first_line, const sa_config *sa);

// Asks for a password on the terminal, and returns it as it's typed. The caller
// frees it with password_free(). Returns NULL, with the error logged, if
// getpass() fails. With no terminal, glibc's getpass() reads standard input
// instead, and returns an empty password at its end.
char *password_ask(const char *prompt, const char *what);

// Stands for a password option given without a value: ask for it.
extern char *DEFAULTPASSWORD;

// Finds or asks for the user's password, if there's a user, and the TLS key's,
// if there's a key file and a password for it, as password_find() and
// password_ask() do. Puts the user and the password in 'config', and the key's
// password in tls->keyfile_pw, in place of the value that says where it is.
//
// An empty answer for the user's password is refused. For the key's, it's
// refused unless the key file can be read and isn't encrypted: then the key
// needs none, and tls->keyfile_pw is set to NULL.
//
// Returns false, with the error logged and no password left in 'config', if
// either can't be had.
bool password_set_config(as_config *config, const char *user, const char *pw,
		as_config_tls *tls, const sa_config *sa);

// Wipes a password from password_find() or password_ask(), and frees it.
void password_free(char *pw);

// Wipes a buffer that held a password, in a way the compiler can't drop.
void password_wipe(char *buf, size_t size);

struct aerospike_s;

// Wipes the copies of the passwords a client holds, which aerospike_destroy()
// frees without wiping: the user's password in its config, and in the copy of
// the config it keeps when AEROSPIKE_CLIENT_CONFIG_URL is set, and the TLS key
// password. Call it after aerospike_close(), when nothing reads them.
void password_wipe_client(struct aerospike_s *as);
