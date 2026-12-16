#!/usr/bin/env bash
#
# End-to-end check of asvalidation over TLS.
#
# 8.1 loads 800 flagged records of about 60 KB each, which 8.2.1 refuses to
# store, and then Aerospike EE 8.2.1 serves them over TLS, since CE has none.
# It checks that:
#
# - On a server that allows only TLS 1.3, connections use TLS 1.3, by default
#   and with each TLS 1.3 cipher suite named. A validation, a fix run and a
#   recheck over it find and fix every record, and the validation's counts are
#   those of a run without TLS.
# - On a server that also allows TLS 1.2, TLS 1.3 is still the default, and
#   --tls-protocols=TLSv1.2 uses TLS 1.2.
# - A client certificate works when the server requires one.
# - asvalidation exits with code 1, for the expected reason, when the TLS
#   versions have nothing in common, the TLS name isn't the certificate's, the
#   CA didn't sign the certificate, or a required client certificate is missing.
#
# The clear port stays open, for the loader and the run without TLS.
#
# Needs docker and openssl, plus bin/asvalidation and bin/test/gen_vector (make
# e2e builds both and runs this script).
#
# E2E_EXEC     command prefix to run the binaries with (default: none)
# E2E_NETWORK  docker network to attach the server to instead of publishing
#              ports 3000 and 4333 (default: none)
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"

# shellcheck source=test/e2e/lib.sh
. test/e2e/lib.sh

n_records=800
work=out/e2e-tls
certs=$work/certs
mkdir -p "$certs"

# Creates a CA: make_ca file name
make_ca() {
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$certs/openssl.cnf" \
		-extensions ca -subj "/CN=$2" -keyout "$certs/$1.key" -out "$certs/$1.pem"
}

# Creates a certificate signed by the CA "ca": make_cert file name extensions
make_cert() {
	openssl req -newkey rsa:2048 -nodes -config "$certs/openssl.cnf" -subj "/CN=$2" \
		-keyout "$certs/$1.key" -out "$certs/$1.csr"
	openssl x509 -req -days 2 -in "$certs/$1.csr" -CA "$certs/ca.pem" \
		-CAkey "$certs/ca.key" -CAcreateserial -extfile "$certs/openssl.cnf" \
		-extensions "$3" -out "$certs/$1.pem"
}

make_certs() {
	cat >"$certs/openssl.cnf" <<-EOF
		[req]
		distinguished_name = dn
		[dn]
		[ca]
		basicConstraints = critical,CA:TRUE
		[server]
		subjectAltName = DNS:asval-tls
		[client]
		extendedKeyUsage = clientAuth
	EOF

	make_ca ca "asval e2e CA"
	make_ca other-ca "asval e2e other CA"
	make_cert server asval-node server
	make_cert client asval-client client

	# The server's user must be able to read its key.
	chmod 644 "$certs"/*.key
}

# Writes test/e2e/aerospike.conf with a TLS service on port 4333:
# write_conf file protocols client-auth
write_conf() {
	local access=

	# With the port published, the server's own address isn't reachable.
	[ -n "$network" ] || access=127.0.0.1

	awk -v protocols="$2" -v client_auth="$3" -v access="$access" '
		{ print }
		/^network \{/ {
			print "\ttls asval-tls {"
			print "\t\tprotocols " protocols
			print "\t\tcert-file /opt/asval/certs/server.pem"
			print "\t\tkey-file /opt/asval/certs/server.key"
			print "\t\tca-file /opt/asval/certs/ca.pem"
			print "\t}\n"
		}
		/^\tservice \{/ {
			print "\t\ttls-address any"
			print "\t\ttls-port 4333"
			print "\t\ttls-name asval-tls"
			print "\t\ttls-authenticate-client " client_auth

			if (access != "") {
				print "\t\ttls-access-address " access
			}
		}' test/e2e/aerospike.conf >"$1"
}

# Runs asvalidation, and sets rc, and counts to the records checked, those with
# findings, and their list/map bins fixed and not fixed.
validate() {
	rc=0
	run bin/asvalidation -n test -o "$work/report.ndjson" -r "$@" \
		>"$work/out" 2>"$work/log" || rc=$?
	counts=$(python3 test/e2e/summary.py "$work/log" --lenient records_scanned \
		records_with_findings vectors.cdt_fixed vectors.cdt_fix_failed 2>/dev/null || true)
}

# expect_counts label counts options...
expect_counts() {
	local label=$1 want=$2
	shift 2

	validate "$@"
	echo "  $label: exit $rc, $counts"
	[ "$rc" = 0 ] || { tail -3 "$work/log"; fail "$label: exit code $rc, expected 0"; }
	[ "$counts" = "$want" ] || fail "$label: expected $want"
	python3 test/e2e/summary.py "$work/log" || fail "$label: standard error"
}

# Checks the TLS version, and optionally the cipher, of every connection of a
# run: expect_session label version cipher options...
expect_session() {
	local label=$1 version=$2 cipher=$3 versions ciphers
	shift 3

	validate -v --tls-log-session-info --max-records 10 "$@"
	versions=$(sed -n 's/^.*TLS version: //p' "$work/log" | sort -u | tr '\n' ' ')
	ciphers=$(sed -n 's/^.*TLS cipher: \([^ ]*\).*/\1/p' "$work/log" | sort -u | tr '\n' ' ')
	echo "  $label: exit $rc, $versions$ciphers"
	[ "$rc" = 0 ] || { tail -3 "$work/log"; fail "$label: exit code $rc, expected 0"; }
	[ "$versions" = "$version " ] || fail "$label: expected $version"
	[ -z "$cipher" ] || [ "$ciphers" = "$cipher " ] || fail "$label: expected $cipher"
}

# Checks that a run can't connect, and that the log says why:
# expect_refused label reason options...
expect_refused() {
	local label=$1 reason=$2
	shift 2

	validate "$@"
	echo "  $label: exit $rc"
	[ "$rc" = 1 ] || fail "$label: exit code $rc, expected 1"
	grep -qE "$reason" "$work/log" ||
		{ tail -3 "$work/log"; fail "$label: the log doesn't say \"$reason\""; }
}

make_certs >"$work/certs.log" 2>&1 || { cat "$work/certs.log"; exit 1; }

server_args=(-v "$repo/$certs:/opt/asval/certs:ro")
[ -n "$network" ] || server_args+=(-p 4333:4333)

tls=(-h "$host:asval-tls:4333" --tls-enable --tls-cafile="$certs/ca.pem")
client=(--tls-certfile="$certs/client.pem" --tls-keyfile="$certs/client.key")
found=$n_records:$n_records:0:0

pull_image "$image_81"
pull_image "$image_821"
new_volume
start_server "$image_81" "$repo/test/e2e/aerospike.conf"
run bin/test/gen_vector bulk -h "$host" -n test -r "$n_records"

echo "===== 8.2.1, TLS 1.3 only"
write_conf "$repo/$work/tls13.conf" TLSv1.3 false
start_server "$image_821" "$repo/$work/tls13.conf"

expect_session "default protocols" TLSv1.3 "" "${tls[@]}"

for cipher in TLS_AES_256_GCM_SHA384 TLS_AES_128_GCM_SHA256 \
	TLS_CHACHA20_POLY1305_SHA256; do
	expect_session "--tls-cipher-suite" TLSv1.3 "$cipher" "${tls[@]}" \
		--tls-protocols=TLSv1.3 --tls-cipher-suite="$cipher"
done

expect_counts "validation without TLS" "$found" -h "$host"
expect_counts "validation" "$found" "${tls[@]}" --parallel 4
expect_counts "fix" "$n_records:$n_records:$n_records:0" "${tls[@]}" --vector-fix
cp "$work/report.ndjson" "$work/fix.ndjson"
expect_counts "recheck of the fix report" "$n_records:0:0:0" "${tls[@]}" \
	--recheck "$work/fix.ndjson"
expect_counts "validation after the fix" "$n_records:0:0:0" "${tls[@]}"

expect_refused "--tls-protocols=TLSv1.2" "alert protocol version" \
	"${tls[@]}" --tls-protocols=TLSv1.2
expect_refused "wrong TLS name" "Invalid TLS name: other" \
	-h "$host:other:4333" --tls-enable --tls-cafile="$certs/ca.pem"
expect_refused "another CA" "certificate verify failed" \
	-h "$host:asval-tls:4333" --tls-enable --tls-cafile="$certs/other-ca.pem"

echo "===== 8.2.1, TLS 1.2 and 1.3, client certificate required"
write_conf "$repo/$work/tls12-13.conf" TLSv1.2,+TLSv1.3 any
start_server "$image_821" "$repo/$work/tls12-13.conf"

expect_session "default protocols" TLSv1.3 "" "${tls[@]}" "${client[@]}"
expect_session "--tls-protocols=TLSv1.2" TLSv1.2 "" "${tls[@]}" "${client[@]}" \
	--tls-protocols=TLSv1.2
expect_counts "validation" "$n_records:0:0:0" "${tls[@]}" "${client[@]}"
expect_refused "no client certificate" "certificate.required" "${tls[@]}"

if [ "$failures" -ne 0 ]; then
	echo "TLS e2e: $failures failure(s)"
	exit 1
fi

echo "TLS e2e: all checks passed"
