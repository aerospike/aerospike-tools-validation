#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

set -xeuo pipefail

function assert_dynamic_deps() {
	local allowed="libc.so.6 libm.so.6 libpthread.so.0 libdl.so.2 librt.so.1
		libssl.so.3 libcrypto.so.3 libssl.so.1.1 libcrypto.so.1.1
		libgcc_s.so.1 libz.so.1 ld-linux-x86-64.so.2 ld-linux-aarch64.so.1"

	local lib fail=0
	local bin="bin/asvalidation"
	local needed
	needed=$(readelf -d "$bin" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $NF); print $NF }')
	echo "asvalidation DT_NEEDED:" $needed
	for lib in $needed; do
		# A here-string, not a pipe: under pipefail, grep -q exiting on the
		# first match can kill printf with SIGPIPE and fail the check.
		if ! grep -qxF "$lib" <<<"$(printf '%s\n' $allowed)"; then
			echo "asvalidation has unexpected dynamic dependency $lib; link it statically or add it to the allowlist and the package depends" >&2
			fail=1
		fi
	done
	return $fail
}

# Fails unless asvalidation loads the host's OpenSSL, any release of it that the
# packages' dependencies accept.
function assert_system_openssl() {
	local bin="bin/asvalidation"
	local lib needed above_floor fail=0

	needed=$(readelf -d "$bin" | awk '/\(NEEDED\)/ { gsub(/[][]/, "", $NF); print $NF }')
	for lib in libssl libcrypto; do
		if ! grep -q "^$lib\.so" <<<"$needed"; then
			echo "asvalidation does not link $lib dynamically; it must load the host's OpenSSL" >&2
			fail=1
		fi
	done

	# awk rather than grep, which fails on el8, where there's no OPENSSL_3 symbol.
	above_floor=$(readelf --dyn-syms -W "$bin" |
		awk 'match($0, /OPENSSL_3\.[0-9]+/) { v = substr($0, RSTART, RLENGTH); if (v != "OPENSSL_3.0") print v }' |
		sort -u | tr '\n' ' ')
	if [ -n "$above_floor" ]; then
		echo "asvalidation needs OpenSSL symbols above 3.0 ($above_floor), but its packages accept any OpenSSL 3" >&2
		fail=1
	fi

	return $fail
}


function build_packages() {
	if [ "${ENV_DISTRO:-}" = "" ]; then
		echo "ENV_DISTRO is not set" >&2
		return 1
	fi
	GIT_DIR=$(git rev-parse --show-toplevel)
	cd "$GIT_DIR" || exit 1

	export CLIENTREPO="$GIT_DIR/client"
	# The client parses all the server sends, so it gets the hardening that
	# asvalidation's own code gets. Ubuntu's compiler sets _FORTIFY_SOURCE, to
	# 3, at -O2 by itself, and a -D would lower it to 2; EL's, Amazon Linux's
	# and Debian's don't set it.
	local client_hardening="-fstack-protector-strong"

	if ! grep -q _FORTIFY_SOURCE <<<"$(cc -O2 -dM -E - </dev/null)"; then
		client_hardening+=" -D_FORTIFY_SOURCE=2"
	fi

	make -C "$CLIENTREPO" -j"$(nproc)" EXT_CFLAGS="$client_hardening"

	# VERSION goes on the command line so the binary and the package names
	# both use it; build/version would add a dev-branch suffix of its own.
	VERSION=${PKG_VERSION:-$(build/version -v)}
	make clean
	make VERSION="$VERSION"

	assert_dynamic_deps
	assert_system_openssl

	echo "build_package.sh version: ${VERSION}"
	echo "building package for $BUILD_DISTRO"
	assert_hardening

	case "$ENV_DISTRO" in
	ubuntu* | debian*) make -C pkg deb VERSION="$VERSION" ;;
	el* | amzn*) make -C pkg rpm VERSION="$VERSION" ;;
	*)
		echo "no package format for $ENV_DISTRO" >&2
		return 1
		;;
	esac
}

# Fails unless the binary is position independent, resolves and write-protects
# its relocations at startup, and has stack protection and FORTIFY_SOURCE
# checks, in its own objects and in the C client's.
function assert_hardening() {
	local bin="bin/asvalidation"
	local header segments dynamic symbols own client fail=0

	header=$(readelf -hW "$bin")
	segments=$(readelf -lW "$bin")
	dynamic=$(readelf -dW "$bin")
	symbols=$(readelf --dyn-syms -W "$bin")

	if ! grep -qE 'Type: +DYN' <<<"$header"; then
		echo "asvalidation isn't a position-independent executable" >&2
		fail=1
	fi
	if ! grep -q GNU_RELRO <<<"$segments" || ! grep -qE 'BIND_NOW|Flags:.* NOW' <<<"$dynamic"; then
		echo "asvalidation isn't linked with full RELRO" >&2
		fail=1
	fi
	if ! grep -q __stack_chk_fail <<<"$symbols"; then
		echo "asvalidation has no stack protection" >&2
		fail=1
	fi
	if ! grep -qE '__[a-z]+_chk@' <<<"$(grep -v __stack_chk_fail <<<"$symbols")"; then
		echo "asvalidation isn't built with FORTIFY_SOURCE" >&2
		fail=1
	fi

	# The binary's symbols can't show which objects have the checks, since the
	# libraries it links import the same functions. So look at asvalidation's
	# own objects, without the bundled Secret Agent client and jansson, and at
	# the client's library.
	own=$(nm -uA obj/*.o 2>/dev/null | grep -Ev '^obj/(sa|jansson)_')
	if ! grep -q __stack_chk_fail <<<"$own"; then
		echo "asvalidation's objects have no stack protection" >&2
		fail=1
	fi
	if ! grep -qE '__[a-z]+_chk$' <<<"$(grep -v __stack_chk_fail <<<"$own")"; then
		echo "asvalidation's objects aren't built with FORTIFY_SOURCE" >&2
		fail=1
	fi

	client=$(nm -u "$CLIENTREPO"/target/*/lib/libaerospike.a 2>/dev/null)
	if ! grep -q __stack_chk_fail <<<"$client"; then
		echo "the C client has no stack protection" >&2
		fail=1
	fi
	if ! grep -qE '__[a-z]+_chk$' <<<"$(grep -v __stack_chk_fail <<<"$client")"; then
		echo "the C client isn't built with FORTIFY_SOURCE" >&2
		fail=1
	fi
	return $fail
}
