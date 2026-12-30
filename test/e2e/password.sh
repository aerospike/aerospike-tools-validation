#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end check of where asvalidation gets passwords from.
#
# Starts Aerospike EE 8.2.1 with access control, and the Aerospike Secret Agent
# with its file backend, and checks that:
#
# - A user logs in with a password from each source: the command line, env:,
#   env-b64:, b64:, file: and secrets:, on the command line and in a config
#   file.
# - A wrong password from the Secret Agent doesn't log in, so the ones above
#   were used, and what it returns isn't read as another source.
# - The Secret Agent is asked over TLS with --sa-ca-file, and not when its
#   certificate isn't from that CA or doesn't name it.
# - A client key's password comes from the Secret Agent too.
# - A password typed at the prompt, for the user and for the client key, is
#   used as typed, even when it looks like env:.
# - asvalidation exits with code 1 for a secret that isn't there, and no log
#   holds a password.
#
# Needs docker and openssl, plus bin/asvalidation (make e2e builds it and runs
# this script).
#
# E2E_EXEC     command prefix to run the binaries with, which passes on ASVAL_*
#              environment variables (default: none)
# E2E_NETWORK  docker network to attach the servers to instead of publishing
#              ports 3000, 4333, 3005 and 3006 (default: none)
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh
# shellcheck source=test/e2e/tls_lib.sh
. test/e2e/tls_lib.sh

# 1.5.0. One agent answers without TLS, and one with it.
image_agent=aerospike/aerospike-secret-agent@sha256:092d91ed7ae07de1b8ca5da59ab356d9475dba21c86f647fc6ab26edc646b5ff
agent=asval-e2e-agent
agent_host=127.0.0.1
[ -z "$network" ] || agent_host=$agent

work=out/e2e-password
certs=$work/certs
mkdir -p "$certs"
password='xyzzy-PASS word'
key_password='xyzzy-KEY word'

trap 'docker rm -f "$agent" "$agent-tls" >/dev/null 2>&1 || true; cleanup' EXIT

b64() {
	printf '%s' "$1" | openssl base64 -A
}

# start_agent name port config-lines: an agent that serves the secrets.
start_agent() {
	local args=(-d --name "$1" -v "$repo/$work:/work:ro")

	if [ -n "$network" ]; then
		args+=(--network "$network")
	else
		args+=(-p "$2:$2")
	fi

	printf 'service:\n  tcp:\n    endpoint: 0.0.0.0:%s\n%ssecret-manager:\n  file:\n    resources:\n      asval: /work/secrets.json\nlog:\n  level: info\n' \
		"$2" "$3" >"$work/$1.yaml"
	docker rm -f "$1" >/dev/null 2>&1 || true
	docker run "${args[@]}" "$image_agent" --config-file "/work/$1.yaml" >/dev/null
}

# Runs asvalidation as the user, and sets rc. With $typed set, it runs on a
# terminal, and $typed is typed at each password prompt.
validate() {
	rc=0

	if [ -n "${typed:-}" ]; then
		python3 test/e2e/type_at_prompt.py "$typed" $exec_prefix bin/asvalidation \
			-h "$host" -n test -o "$work/report.ndjson" -r -v -U asval "$@" \
			>"$work/log" 2>&1 || rc=$?
		: >"$work/out"
	else
		run bin/asvalidation -h "$host" -n test -o "$work/report.ndjson" -r -v -U asval "$@" \
			>"$work/out" 2>"$work/log" || rc=$?
	fi

	! grep -qE 'xyzzy|eHl6enk' "$work/log" "$work/out" || fail "$*: logged a password"
}

# expect_login label options...
expect_login() {
	local label=$1
	shift

	validate "$@"
	echo "  $label: exit $rc"
	[ "$rc" = 0 ] || { tail -3 "$work/log"; fail "$label: exit code $rc, expected 0"; }
}

# expect_refused label reason options...
expect_refused() {
	local label=$1 reason=$2
	shift 2

	validate "$@"
	echo "  $label: exit $rc"
	[ "$rc" = 1 ] || fail "$label: exit code $rc, expected 1"
	grep -qiE "$reason" "$work/log" ||
		{ tail -3 "$work/log"; fail "$label: the log doesn't say \"$reason\""; }
}

# write_config line...: a config file with these lines, and nothing from the
# user's own.
write_config() {
	printf '%s\n' "$@" >"$work/astools.conf"
}

make_certs >"$work/certs.log" 2>&1 || { cat "$work/certs.log"; exit 1; }
# The agent's certificate names the address it's asked at. The other one
# doesn't.
printf '[agent]\nsubjectAltName = IP:127.0.0.1,DNS:%s-tls\n' "$agent" >>"$certs/openssl.cnf"
make_cert agent asval-agent agent >>"$work/certs.log" 2>&1
openssl rsa -aes256 -in "$certs/client.key" -passout "pass:$key_password" \
	-out "$certs/client-enc.key" >>"$work/certs.log" 2>&1
chmod 644 "$certs"/*.key

cat >"$work/secrets.json" <<-EOF
	{
	  "password": "$(b64 "$password")",
	  "key": "$(b64 "$key_password")",
	  "wrong": "$(b64 xyzzy-wrong)",
	  "form": "$(b64 env:ASVAL_PASSWORD)"
	}
EOF
tls_lines() {
	printf '    tls:\n      cert-file: /work/certs/%s.pem\n      key-file: /work/certs/%s.key\n' "$1" "$1"
}

server_args=(-v "$repo/$certs:/opt/asval/certs:ro")
[ -n "$network" ] || server_args+=(-p 4333:4333)
pull_image "$image_ee"
pull_image "$image_agent"
new_volume
write_conf "$repo/$work/server.conf" TLSv1.2,+TLSv1.3 any
printf 'security {\n}\n' >>"$repo/$work/server.conf"
asinfo_args=(-U admin -P admin)
start_server "$image_ee" "$repo/$work/server.conf"
docker exec "$name" asadm -U admin -P admin --enable -e \
	"manage acl create user asval password '$password' roles read-write" >"$work/user.log" 2>&1 ||
	{ cat "$work/user.log"; exit 1; }
start_agent "$agent" 3005 ""
start_agent "$agent-tls" 3006 "$(tls_lines agent)
"
sleep 2

export ASVAL_PASSWORD=$password
ASVAL_PASSWORD_B64=$(b64 "$password")
export ASVAL_PASSWORD_B64
printf '%s\n' "$password" >"$work/password"
sa=(--sa-address "$agent_host")
tls_host=$agent_host
[ -z "$network" ] || tls_host=$agent-tls
sa_tls=(--sa-address "$tls_host:3006" --sa-ca-file "$certs/ca.pem")

echo "===== passwords, on 8.2.1 with access control"
alone=(--no-config-file)
expect_refused "a wrong password" "error while connecting" "${alone[@]}" -P wrong
expect_login "on the command line" "${alone[@]}" -P "$password"
expect_login "env:" "${alone[@]}" -P env:ASVAL_PASSWORD
expect_login "env-b64:" "${alone[@]}" -P env-b64:ASVAL_PASSWORD_B64
expect_login "b64:" "${alone[@]}" "-Pb64:$ASVAL_PASSWORD_B64"
expect_login "file:" "${alone[@]}" -P "file:$work/password"
expect_login "secrets:" "${alone[@]}" -P secrets:asval:password "${sa[@]}"
expect_login "secrets:, options after and before" "${alone[@]}" "${sa[@]}" -P secrets:asval:password
expect_refused "secrets:, a wrong password" "error while connecting" "${alone[@]}" \
	-P secrets:asval:wrong "${sa[@]}"
expect_refused "secrets:, a value that looks like env:" "error while connecting" \
	"${alone[@]}" -P secrets:asval:form "${sa[@]}"
expect_refused "secrets:, no such secret" "could not get the password secrets:asval:none" \
	"${alone[@]}" -P secrets:asval:none "${sa[@]}"

only=(--only-config-file "$work/astools.conf")
write_config '[cluster]' 'password = "env:ASVAL_PASSWORD"'
expect_login "config file, env:" "${only[@]}"
write_config '[cluster]' 'password = "env-b64:ASVAL_PASSWORD_B64"'
expect_login "config file, env-b64:" "${only[@]}"
write_config '[cluster]' 'password = "secrets:asval:password"' \
	'[secret-agent]' "sa-address = \"$agent_host\"" 'sa-port = 3005' 'sa-timeout = 3000'
expect_login "config file, secrets:" "${only[@]}"
write_config '[cluster]' "password = \"b64:$ASVAL_PASSWORD_B64\""
expect_login "config file, b64:" "${only[@]}"
write_config '[cluster]' "password = \"file:$work/password\""
expect_login "config file, file:" "${only[@]}"

echo "===== the Secret Agent over TLS"
expect_login "--sa-ca-file" "${alone[@]}" -P secrets:asval:password "${sa_tls[@]}"
expect_refused "another CA" "certificate verify failed" "${alone[@]}" \
	-P secrets:asval:password "${sa_tls[@]}" --sa-ca-file "$certs/other-ca.pem"
expect_refused "no --sa-ca-file" "could not get the password" "${alone[@]}" \
	-P secrets:asval:password --sa-address "$tls_host:3006"
start_agent "$agent-tls" 3006 "$(tls_lines server)
"
sleep 2
expect_refused "a certificate for another host" "mismatch|verify failed" "${alone[@]}" \
	-P secrets:asval:password "${sa_tls[@]}"

echo "===== the client key's password"
tls=(-h "$host:asval-tls:4333" --tls-enable --tls-cafile="$certs/ca.pem"
	--tls-certfile="$certs/client.pem" --tls-keyfile="$certs/client-enc.key"
	-P env:ASVAL_PASSWORD)
expect_login "secrets:" "${alone[@]}" "${tls[@]}" --tls-keyfile-password=secrets:asval:key "${sa[@]}"
expect_login "b64:" "${alone[@]}" "${tls[@]}" "--tls-keyfile-password=b64:$(b64 "$key_password")"
expect_refused "secrets:, a wrong password" "error while connecting" "${alone[@]}" \
	"${tls[@]}" --tls-keyfile-password=secrets:asval:wrong "${sa[@]}"

# A bare -P or --tls-keyfile-password asks on the terminal, which doesn't show
# what's typed. What's typed is the password, even when it looks like env:.
echo "===== passwords typed at the prompt"
export ASVAL_KEY_PASSWORD=$key_password
typed=$password
expect_login "the user's password" "${alone[@]}" -P
typed=env:ASVAL_PASSWORD
expect_refused "the user's password, env:" "error while connecting" "${alone[@]}" -P
typed=$key_password
expect_login "the key's password" "${alone[@]}" "${tls[@]}" --tls-keyfile-password
typed=env:ASVAL_KEY_PASSWORD
expect_refused "the key's password, env:" "error while connecting" "${alone[@]}" \
	"${tls[@]}" --tls-keyfile-password
typed=

if [ "$failures" -ne 0 ]; then
	echo "password e2e: $failures failure(s)"
	exit 1
fi

echo "password e2e: all checks passed"
