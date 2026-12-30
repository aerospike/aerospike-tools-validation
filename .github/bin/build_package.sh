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

# Builds the C client, which parses all the server sends, with the hardening that
# asvalidation's own code gets.
function build_client() {
	# Ubuntu's compiler sets _FORTIFY_SOURCE at -O2 by itself (2 on 22.04, 3 from
	# 24.04, which a -D would lower), and EL's, Amazon Linux's and Debian's don't.
	local hardening="-fstack-protector-strong"

	if ! grep -q _FORTIFY_SOURCE <<<"$(cc -O2 -dM -E - </dev/null)"; then
		hardening+=" -D_FORTIFY_SOURCE=2"
	fi

	# Neither make below rebuilds what was built with other flags.
	make -C "$CLIENTREPO" clean

	# mod-lua compiles Lua with -fno-stack-protector. So build liblua.a first, by
	# mod-lua's own rule, with the hardening in CPPFLAGS: make puts those after
	# mod-lua's CFLAGS, and the compiler goes by the last option. The client's
	# build then keeps this liblua.a.
	make -C "$CLIENTREPO/modules/mod-lua" -j"$(nproc)" \
		COMMON="$CLIENTREPO/modules/common" LUAMOD="$CLIENTREPO/modules/lua" \
		CPPFLAGS="$hardening" "$CLIENTREPO/modules/lua/liblua.a"

	# In CC rather than EXT_CFLAGS: the client gives mod-lua an EXT_CFLAGS of its
	# own in place of the caller's (CLIENT-6326).
	make -C "$CLIENTREPO" -j"$(nproc)" CC="cc $hardening"
}

function build_packages() {
	if [ "${ENV_DISTRO:-}" = "" ]; then
		echo "ENV_DISTRO is not set" >&2
		return 1
	fi
	GIT_DIR=$(git rev-parse --show-toplevel)
	cd "$GIT_DIR" || exit 1

	export CLIENTREPO="$GIT_DIR/client"
	build_client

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

# Prints the static libraries whose code is in asvalidation and that were built
# here, one a line: those in the linker's map, and the three that the C client's
# build copies into libaerospike.a. It leaves out the distro's and the compiler's
# own, which aren't ours to harden: Debian's and Ubuntu's in
# /usr/lib/<arch>-linux-gnu, gcc's in /usr/lib/gcc, and glibc's
# lib*_nonshared.a. The rest of /usr/lib64 is checked, since install_deps.sh
# builds libyaml.a into it on EL and Amazon Linux.
function static_libraries() {
	local map="$1"
	local platform
	platform="$(uname -s)-$(uname -m)"
	{
		# The map opens with a list of the archive members linked. In it a line is
		# "path/libx.a(member.o)", or indented, or blank. Which section follows
		# depends on the linker, and it can name other libraries.
		awk '/^Archive member included/ { list = 1; next }
			list && /^[^ \t]+\.a\(/ { sub(/\.a\(.*/, ".a"); print; next }
			list && /^[^ \t]/ { exit }' "$map"
		echo "$CLIENTREPO/modules/common/target/$platform/lib/libaerospike-common.a"
		echo "$CLIENTREPO/modules/mod-lua/target/$platform/lib/libmod_lua.a"
		echo "$CLIENTREPO/modules/lua/liblua.a"
	} |
		# gcc finds a -l library as /usr/lib/gcc/<arch>/<n>/../../../../lib64/libx.a
		sed -E -e ':up' -e 's#/[^/]*[^/.]/\.\./#/#' -e 't up' |
		grep -vE '^(/usr)?/lib/([a-z0-9_]+-linux-gnu|gcc)/|^(/usr)?/lib64/lib[a-z]+_nonshared\.a$' | sort -u
}

# assert_part_hardened [--stack-only] <part> <file>...: fails, naming the part,
# unless its objects or libraries have stack protection and FORTIFY_SOURCE checks.
# --stack-only skips the FORTIFY_SOURCE check. The compiler adds the checks only to
# functions that need them, so one object with each is enough: a part is built
# with one set of flags.
function assert_part_hardened() {
	local stack_only=0

	if [ "$1" = --stack-only ]; then
		stack_only=1
		shift
	fi

	local part="$1"
	local symbols fail=0
	shift

	# With no file, nm would read ./a.out.
	if [ $# -eq 0 ]; then
		echo "can't read the symbols of $part: it has no objects" >&2
		return 1
	fi
	if ! symbols=$(nm -u "$@" | sed -nE 's/^ +U (__stack_chk_fail|__[a-z_]+_chk)$/\1/p' | sort -u); then
		echo "can't read the symbols of $part" >&2
		return 1
	fi
	if ! grep -qx __stack_chk_fail <<<"$symbols"; then
		echo "$part has no stack protection" >&2
		fail=1
	fi
	if [ "$stack_only" -eq 0 ] && ! grep -q '_chk$' <<<"$symbols"; then
		echo "$part isn't built with FORTIFY_SOURCE" >&2
		fail=1
	fi
	return $fail
}

# Fails unless the binary is position independent, resolves and write-protects
# its relocations at startup, and has stack protection and FORTIFY_SOURCE
# checks, in its own objects and in each part built here that it links.
function assert_hardening() {
	local bin="bin/asvalidation"
	local header segments dynamic libraries lib own client fail=0
	local client_lib modules unchecked

	header=$(readelf -hW "$bin")
	segments=$(readelf -lW "$bin")
	dynamic=$(readelf -dW "$bin")

	if ! grep -qE 'Type: +DYN' <<<"$header"; then
		echo "asvalidation isn't a position-independent executable" >&2
		fail=1
	fi
	if ! grep -q GNU_RELRO <<<"$segments" || ! grep -qE 'BIND_NOW|Flags:.* NOW' <<<"$dynamic"; then
		echo "asvalidation isn't linked with full RELRO" >&2
		fail=1
	fi

	# The binary's symbols can't show which part has the checks, since they all
	# import the same functions. So look at each by itself. The C client's own
	# objects too: libaerospike.a holds other parts, which would pass for them.
	mapfile -t own < <(find obj -name '*.o' ! -name 'sa_*' ! -name 'jansson_*')
	mapfile -t client < <(find "$CLIENTREPO/target/$(uname -s)-$(uname -m)/obj" -name '*.o')
	assert_part_hardened "asvalidation's own code" "${own[@]}" || fail=1
	# At level 2 the Secret Agent client makes no call that FORTIFY_SOURCE can check.
	assert_part_hardened --stack-only "the Secret Agent client" obj/sa_*.o || fail=1
	assert_part_hardened jansson obj/jansson_*.o || fail=1
	assert_part_hardened "the C client" "${client[@]}" || fail=1

	libraries=$(static_libraries "$bin.map")
	# Without these the map wasn't read right, and the check would miss them.
	for lib in libaerospike.a libtoml.a; do
		if ! grep -q "/$lib$" <<<"$libraries"; then
			echo "$lib isn't in $bin.map" >&2
			fail=1
		fi
	done
	for lib in $libraries; do
		assert_part_hardened "$lib" "$lib" || fail=1
	done

	# libaerospike.a passes when any of its members has the checks. So each has to
	# belong to a part checked above: the client's own objects or its modules.
	client_lib=$(grep '/libaerospike\.a$' <<<"$libraries" || true)
	mapfile -t modules < <(grep -E '/(libaerospike-common|libmod_lua|liblua)\.a$' <<<"$libraries")
	if [ "${#modules[@]}" -ne 3 ]; then
		echo "the C client's modules aren't all among the libraries to check: ${modules[*]}" >&2
		fail=1
	fi
	if [ -n "$client_lib" ]; then
		unchecked=$(comm -23 <(ar t "$client_lib" | sort -u) \
			<({
				[ "${#client[@]}" -eq 0 ] || basename -a "${client[@]}"
				for lib in "${modules[@]}"; do ar t "$lib"; done
			} | sort -u))
		if [ -n "$unchecked" ]; then
			echo "$client_lib has members that belong to no part checked:" $unchecked >&2
			fail=1
		fi
	fi

	if [ "$fail" -eq 0 ]; then
		echo "hardened: asvalidation, the Secret Agent client, jansson, the C client and" $libraries
	fi
	return $fail
}
