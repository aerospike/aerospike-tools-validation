#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end check of an asvalidation el9 rpm on OpenSSL in FIPS mode.
#
# Forces the OpenSSL of a RHEL 9 container (UBI 9.6) into FIPS mode with
# OPENSSL_FORCE_FIPS_MODE=1, installs the rpm there, and checks against
# Aerospike EE 8.2.1 on TLS, with access control on, that:
#
# - The rpm installs in FIPS mode, where rpm can't check MD5 file digests.
# - PKI logins scan over TLS 1.2 and 1.3, and a fix run and a recheck of its
#   report work.
# - ChaCha20, which isn't FIPS-approved, is refused over both versions, though
#   the same connections work without FIPS mode.
#
# It forces FIPS mode because CI runners and Docker Desktop can't boot a kernel
# in FIPS mode.
#
# Needs docker, python3 and openssl, and bin/test/gen_vector (make e2e-fips
# builds it and runs this script).
#
# fips.sh RPM     the rpm must be for docker's architecture
#
set -euo pipefail

rpm=$(cd "$(dirname "${1:?usage: fips.sh RPM}")" && pwd)/$(basename "$1")
[ -f "$rpm" ] || { echo "no such file: $rpm" >&2; exit 1; }
repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

# The container shares the server's network, so neither variable applies.
unset E2E_EXEC E2E_NETWORK

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh
# shellcheck source=test/e2e/tls_lib.sh
. test/e2e/tls_lib.sh

# RHEL 9.6, with OpenSSL 3.2. The rpm is built against a newer one.
ubi=redhat/ubi9:9.6
box=$name-fips
n_records=100
work=out/e2e-fips
certs=$work/certs
mkdir -p "$certs"

trap 'docker rm -f "$box" >/dev/null 2>&1 || true; cleanup' EXIT

# in_box fips-mode command...: fips-mode is 1 or 0.
in_box() {
	local mode=$1 env=()
	shift
	[ "$mode" = 0 ] || env=(-e OPENSSL_FORCE_FIPS_MODE=1)
	docker exec ${env[@]+"${env[@]}"} "$box" "$@"
}

# Runs asvalidation, and sets rc: validate fips-mode options...
validate() {
	local mode=$1
	shift
	rc=0
	in_box "$mode" asvalidation "${tls[@]}" -n test -o /tmp/report.ndjson -r "$@" \
		>"$work/out" 2>"$work/log" || rc=$?
}

# expect_scan label fips-mode records-with-findings options...
expect_scan() {
	local label=$1 mode=$2 want="$n_records:$3" counts
	shift 3

	validate "$mode" "$@"
	counts=$(python3 test/e2e/summary.py "$work/log" --lenient records_scanned \
		records_with_findings 2>/dev/null || true)
	echo "  $label: exit $rc, $counts"
	[ "$rc" = 0 ] || { tail -3 "$work/log"; fail "$label: exit code $rc, expected 0"; }
	[ "$counts" = "$want" ] || fail "$label: expected $want"
}

# expect_version label version options...: a FIPS-mode scan on that TLS version.
expect_version() {
	local label=$1 version=$2 versions
	shift 2

	expect_scan "$label" 1 "$n_records" -v --tls-log-session-info "$@"
	versions=$(sed -n 's/^.*TLS version: //p' "$work/log" | sort -u | tr '\n' ' ')
	[ "$versions" = "$version " ] || fail "$label: connected with $versions"
}

# expect_chacha_refused label options...: refused in FIPS mode, and only then.
expect_chacha_refused() {
	local label=$1
	shift

	expect_scan "$label, no FIPS mode" 0 "$n_records" "$@"
	validate 1 "$@"
	echo "  $label, FIPS mode: exit $rc"
	[ "$rc" = 1 ] || fail "$label: exit code $rc, expected 1"
	grep -qiE "cipher" "$work/log" ||
		{ tail -3 "$work/log"; fail "$label: the log doesn't name the cipher"; }
}

make_certs >"$work/certs.log" 2>&1 || { cat "$work/certs.log"; exit 1; }

server_args=(-v "$repo/$certs:/opt/asval/certs:ro")
# The client certificate's common name is the PKI user.
tls=(-h 127.0.0.1:asval-tls:4333 --tls-enable --tls-cafile=/certs/ca.pem
	--tls-certfile=/certs/client.pem --tls-keyfile=/certs/client.key --auth PKI)

pull_image "$image_81"
pull_image "$image_ee"
new_volume

# 8.2.1 refuses to store the records with findings, so 8.1 loads them.
start_server "$image_81" "$repo/test/e2e/aerospike.conf"
run bin/test/gen_vector bulk -h "$host" -n test -r "$n_records"

write_conf "$repo/$work/server.conf" TLSv1.2,+TLSv1.3 any
printf 'security {\n}\n' >>"$repo/$work/server.conf"
# With access control on, start_server's check needs a login.
asinfo_args=(-U admin -P admin)
start_server "$image_ee" "$repo/$work/server.conf"
docker exec "$name" asadm -U admin -P admin --enable -e \
	"manage acl create user asval-client password unused roles read-write" >"$work/user.log" 2>&1 ||
	{ cat "$work/user.log"; exit 1; }

docker rm -f "$box" >/dev/null 2>&1 || true
docker run -d --name "$box" --network "container:$name" -v "$repo/$certs:/certs:ro" \
	-v "$rpm:/tmp/$(basename "$rpm"):ro" "$ubi" sleep infinity >/dev/null
# Guards the checks below: FIPS mode is on, and only where it's asked for.
in_box 0 openssl md5 /etc/os-release >/dev/null || fail "MD5 is refused without FIPS mode"
in_box 1 openssl sha256 /etc/os-release >/dev/null || fail "SHA-256 is refused in FIPS mode"
! in_box 1 openssl md5 /etc/os-release >/dev/null 2>&1 || fail "MD5 works in FIPS mode"

openssl_before=$(in_box 0 rpm -q openssl-libs)
in_box 1 dnf -y install "/tmp/$(basename "$rpm")" >"$work/install.log" 2>&1 ||
	{ tail "$work/install.log"; echo "dnf install in FIPS mode failed, see $work/install.log"; exit 1; }
echo "===== $(in_box 0 rpm -q aerospike-asvalidation) on $(in_box 0 rpm -q openssl-libs)"
[ "$(in_box 0 rpm -q openssl-libs)" = "$openssl_before" ] ||
	fail "installing the rpm replaced $openssl_before"

expect_version "PKI login" TLSv1.3
expect_version "PKI login, --tls-protocols=TLSv1.2" TLSv1.2 --tls-protocols=TLSv1.2
expect_chacha_refused "ChaCha20 over TLS 1.2" --tls-protocols=TLSv1.2 \
	--tls-cipher-suite=ECDHE-RSA-CHACHA20-POLY1305
expect_chacha_refused "ChaCha20 over TLS 1.3" --tls-protocols=TLSv1.3 \
	--tls-cipher-suite=TLS_CHACHA20_POLY1305_SHA256
expect_scan "fix" 1 "$n_records" --vector-fix
in_box 0 cp /tmp/report.ndjson /tmp/fix.ndjson
expect_scan "recheck of the fix report" 1 0 --recheck /tmp/fix.ndjson

if [ "$failures" -ne 0 ]; then
	echo "FIPS e2e: $failures failure(s)"
	exit 1
fi

echo "FIPS e2e: all checks passed"
