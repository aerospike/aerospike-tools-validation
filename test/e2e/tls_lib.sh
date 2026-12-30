# shellcheck shell=bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Shared by the TLS e2e scripts: the certificates and the server's TLS config.
# Source it after lib.sh, and set certs to the folder for the certificates.

# Creates a CA: make_ca file name
make_ca() {
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$certs/openssl.cnf" \
		-extensions ca -subj "/CN=$2" -keyout "$certs/$1.key" -out "$certs/$1.pem"
}

# Creates a certificate signed by the CA "ca": make_cert file name extensions
make_cert() {
	openssl req -newkey rsa:2048 -nodes -config "$certs/openssl.cnf" -subj "/CN=$2" \
		-keyout "$certs/$1.key" -out "$certs/$1.csr" &&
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

	# Callers run this on the left of ||, where set -e doesn't apply, so each
	# step's failure is returned.
	make_ca ca "asval e2e CA" &&
	make_ca other-ca "asval e2e other CA" &&
	make_cert server asval-node server &&
	make_cert client asval-client client &&
	# The server's user must be able to read its key.
	chmod 644 "$certs"/*.key || return 1
}

# Writes to file a copy of test/e2e/aerospike.conf with a TLS service on port 4333:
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
