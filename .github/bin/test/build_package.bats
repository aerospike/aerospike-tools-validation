#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Tests for build_package.sh: that assert_hardening stops a package build when
# any part of asvalidation wasn't built with the hardening flags, and names the
# part, and that build_client passes the flags to Lua and mod-lua.
#
# assert_hardening runs on a small tree laid out like asvalidation's, compiled
# and linked with gcc, so it reads a real linker map. Linux only.

setup() {
  [ "$(uname -s)" = Linux ] || skip "needs GNU ld and readelf"
  SCRIPT="$(cd "$BATS_TEST_DIRNAME/.." && pwd)/build_package.sh"
  cd "$BATS_TEST_TMPDIR" || return 1
  export CLIENTREPO="$PWD/client"
  PLATFORM="$(uname -s)-$(uname -m)"
  CLIENT_OBJ="$CLIENTREPO/target/$PLATFORM/obj/aerospike/aerospike.o"
  CLIENT_LIB="$CLIENTREPO/target/$PLATFORM/lib/libaerospike.a"
  COMMON_LIB="$CLIENTREPO/modules/common/target/$PLATFORM/lib/libaerospike-common.a"
  MOD_LUA_LIB="$CLIENTREPO/modules/mod-lua/target/$PLATFORM/lib/libmod_lua.a"
  LUA_LIB="$CLIENTREPO/modules/lua/liblua.a"
  mkdir -p bin obj src/toml parts "${CLIENT_OBJ%/*}" "${CLIENT_LIB%/*}" \
    "${COMMON_LIB%/*}" "${MOD_LUA_LIB%/*}" "${LUA_LIB%/*}"
}

# compile <part> <output> [cflags...]: compiles a function named <part>
# whose strcpy into a stack buffer needs both checks
compile() {
  local part="$1" out="$2"
  shift 2
  printf '#include <string.h>\nint %s(const char* s) { char b[32]; strcpy(b, s); return b[0]; }\n' \
    "$part" >"parts/$part.c"
  gcc -O2 -fPIE "$@" -c "parts/$part.c" -o "$out"
}

# build [bare part] [link flags...]: builds and links the tree, every part
# hardened but the bare one
build() {
  local bare="${1:-}" part flags
  shift || true
  for part in own sa jansson toml client common mod_lua lua extra; do
    flags="-fstack-protector-strong -U_FORTIFY_SOURCE -D_FORTIFY_SOURCE=2"
    [ "$part" != "$bare" ] || flags="-fno-stack-protector -U_FORTIFY_SOURCE"
    # shellcheck disable=SC2086
    compile "$part" "parts/$part.o" $flags
  done
  cat >parts/main.c <<'C'
int own(const char*); int sa(const char*); int jansson(const char*);
int toml(const char*); int client(const char*); int common(const char*);
int mod_lua(const char*); int lua(const char*); int extra(const char*);
int main(int n, char** v) {
  (void)n;
  return own(*v) + sa(*v) + jansson(*v) + toml(*v) + client(*v) + common(*v) +
         mod_lua(*v) + lua(*v) + extra(*v);
}
C
  gcc -O2 -fPIE -c parts/main.c -o obj/backup.o
  cp parts/own.o obj/utils.o
  cp parts/sa.o obj/sa_client.o
  cp parts/jansson.o obj/jansson_load.o
  cp parts/client.o "$CLIENT_OBJ"
  rm -f src/toml/libtoml.a "$COMMON_LIB" "$MOD_LUA_LIB" "$LUA_LIB" "$CLIENT_LIB" libextra.a
  ar rcs src/toml/libtoml.a parts/toml.o
  ar rcs "$COMMON_LIB" parts/common.o
  ar rcs "$MOD_LUA_LIB" parts/mod_lua.o
  ar rcs "$LUA_LIB" parts/lua.o
  ar rcs "$CLIENT_LIB" "$CLIENT_OBJ" parts/common.o parts/mod_lua.o parts/lua.o
  ar rcs libextra.a parts/extra.o
  if [ $# -eq 0 ]; then set -- -pie -Wl,-z,relro,-z,now; fi
  # as the Makefile links it
  gcc "$@" -Wl,-Map=bin/asvalidation.map -o bin/asvalidation obj/*.o \
    "$CLIENT_LIB" "$PWD/libextra.a" -Lsrc/toml -Wl,-l,:libtoml.a
}

run_assert_hardening() {
  run bash -c 'source "$1"; { set +x; } 2>/dev/null; assert_hardening' _ "$SCRIPT"
}

# fails_only <message>...: the last run failed with these messages only
fails_only() {
  # One && chain, because set -e is off in here when the caller adds a ||
  [ "$status" -ne 0 ] &&
    [ "$(sort <<<"$output")" = "$(printf '%s\n' "$@" | sort)" ]
}

@test "a hardened build passes, and lists its libraries" {
  build
  run_assert_hardening
  [ "$status" -eq 0 ]
  local lib
  for lib in "$CLIENT_LIB" "$COMMON_LIB" "$MOD_LUA_LIB" "$LUA_LIB" src/toml/libtoml.a "$PWD/libextra.a"; do
    grep -qF -- " $lib" <<<"$output"
  done
}

@test "the distro's and the compiler's libraries are skipped, but not one built here" {
  # The paths ld writes, on EL and Amazon Linux first, then on Debian and Ubuntu.
  # install_deps.sh builds /usr/lib64/libyaml.a, and libbuilt.a stands for another
  # built there and linked with -l.
  cat >map <<'MAP'
Archive member included to satisfy reference by file (symbol)

/usr/lib64/libyaml.a(api.o)   obj/conf.o (yaml_parser_initialize)
/usr/lib/gcc/x86_64-redhat-linux/11/../../../../lib64/libbuilt.a(built.o)
                              obj/conf.o (built)
/usr/lib64/libc_nonshared.a(atexit.oS)
                              obj/backup.o (atexit)
/usr/lib/gcc/x86_64-redhat-linux/11/libgcc.a(_popcountdi2.o)
                              obj/utils.o (__popcountdi2)
/usr/lib/x86_64-linux-gnu/libyaml.a(api.o)
                              obj/conf.o (yaml_parser_initialize)
/usr/lib/gcc/aarch64-linux-gnu/13/../../../aarch64-linux-gnu/libz.a(inflate.o)
                              obj/conf.o (inflate)
/usr/lib/gcc/aarch64-linux-gnu/13/libgcc.a(lse-init.o)
                              obj/utils.o (__aarch64_have_lse_atomics)
/usr/local/lib/x86_64-linux-gnu/libfoo.a(foo.o)
                              obj/utils.o (foo)

Memory Configuration
MAP
  run bash -c 'source "$1"; { set +x; } 2>/dev/null; static_libraries map' _ "$SCRIPT"
  [ "$status" -eq 0 ]
  [ "$(sort <<<"$output")" = "$(printf '%s\n' /usr/lib64/libyaml.a /usr/lib64/libbuilt.a \
    /usr/local/lib/x86_64-linux-gnu/libfoo.a \
    "$COMMON_LIB" "$MOD_LUA_LIB" "$LUA_LIB" | sort)" ]
}

@test "each part is named when it isn't hardened" {
  declare -A names=([own]="asvalidation's own code" [jansson]=jansson
    [toml]=src/toml/libtoml.a [client]="the C client" [common]="$COMMON_LIB"
    [mod_lua]="$MOD_LUA_LIB" [lua]="$LUA_LIB" [extra]="$PWD/libextra.a")
  local part
  for part in "${!names[@]}"; do
    build "$part"
    run_assert_hardening
    fails_only "${names[$part]} has no stack protection" \
      "${names[$part]} isn't built with FORTIFY_SOURCE" || {
      echo "$part: $output"
      return 1
    }
  done
}

@test "the Secret Agent client needs only stack protection" {
  build sa
  run_assert_hardening
  fails_only "the Secret Agent client has no stack protection"
}

@test "a part with stack protection but no FORTIFY_SOURCE fails" {
  build
  compile lua parts/lua.o -fstack-protector-strong -U_FORTIFY_SOURCE
  rm "$LUA_LIB"
  ar rcs "$LUA_LIB" parts/lua.o
  run_assert_hardening
  fails_only "$LUA_LIB isn't built with FORTIFY_SOURCE"
}

@test "only the map's list of linked members is read" {
  build
  # some linkers, RHEL 10's among them, write this section after the list
  awk '/^(Discarded input sections|There are no discarded|Memory Configuration)/ && !done {
      done = 1
      print "Merging program properties\n"
      print "Removed property 0xc0000000 to merge /usr/lib64/Scrt1.o (0x3) and /x/libother.a(y.o) (not found)"
      print "/x/libother.a(z.o) (not found)\n"
    }
    { print }' bin/asvalidation.map >map
  grep -q libother map
  mv map bin/asvalidation.map
  run_assert_hardening
  [ "$status" -eq 0 ]
  [[ "$output" != *libother* ]]
}

@test "a missing library or object fails" {
  build
  rm "$LUA_LIB" "$CLIENT_OBJ"
  # what nm reads when it's given no file
  cp parts/client.o a.out
  run_assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"can't read the symbols of $LUA_LIB"* ]]
  [[ "$output" == *"can't read the symbols of the C client"* ]]
}

@test "a missing or empty linker map fails" {
  build
  : >bin/asvalidation.map
  run_assert_hardening
  fails_only "libaerospike.a isn't in bin/asvalidation.map" "libtoml.a isn't in bin/asvalidation.map"

  rm bin/asvalidation.map
  run_assert_hardening
  [ "$status" -ne 0 ]
  [[ "$output" == *"libtoml.a isn't in bin/asvalidation.map"* ]]
}

@test "the binary has to be position independent, with full RELRO" {
  build "" -no-pie -Wl,-z,relro,-z,now
  run_assert_hardening
  fails_only "asvalidation isn't a position-independent executable"

  build "" -pie -Wl,-z,relro,-z,lazy
  run_assert_hardening
  fails_only "asvalidation isn't linked with full RELRO"
}

@test "a member of libaerospike.a that belongs to no part checked fails" {
  build
  compile stray parts/stray.o -fno-stack-protector -U_FORTIFY_SOURCE
  ar rs "$CLIENT_LIB" parts/stray.o
  run_assert_hardening
  fails_only "$CLIENT_LIB has members that belong to no part checked: stray.o"
}

@test "the C client's modules have to be among the libraries checked" {
  build
  # static_libraries, if it lost sight of one
  run bash -c 'source "$1"; { set +x; } 2>/dev/null
    eval "all_$(declare -f static_libraries)"
    static_libraries() { all_static_libraries "$@" | grep -v libmod_lua; }
    assert_hardening' _ "$SCRIPT"
  [ "$status" -ne 0 ]
  [[ "$output" == *"the C client's modules aren't all among the libraries to check"* ]]
  [[ "$output" == *"$CLIENT_LIB has members that belong to no part checked: mod_lua.o"* ]]
}

# run_build_client [setup]: runs build_client with a make that prints its arguments
run_build_client() {
  run bash -c 'source "$1"; { set +x; } 2>/dev/null
    make() { echo "$*"; }
    eval "$2"
    build_client' _ "$SCRIPT" "${1:-}"
  [ "$status" -eq 0 ]
  [ "${#lines[@]}" -eq 3 ]
}

@test "the client is cleaned, then Lua is built, then the client, with the hardening flags" {
  run_build_client
  [ "${lines[0]}" = "-C $CLIENTREPO clean" ]

  # by mod-lua's own rule, with none of its flags repeated here
  [[ "${lines[1]}" == "-C $CLIENTREPO/modules/mod-lua "* ]]
  [[ "${lines[1]}" == *" COMMON=$CLIENTREPO/modules/common "* ]]
  [[ "${lines[1]}" == *" LUAMOD=$CLIENTREPO/modules/lua "* ]]
  [[ "${lines[1]}" == *" CPPFLAGS=-fstack-protector-strong"* ]]
  [[ "${lines[1]}" == *" $CLIENTREPO/modules/lua/liblua.a" ]]
  [[ "${lines[1]}" != *" CFLAGS="* ]]
  [[ "${lines[1]}" != *"-march"* ]]
  [[ "${lines[1]}" != *"-mcpu"* ]]

  # in CC, which the client passes on to mod-lua
  [[ "${lines[2]}" == "-C $CLIENTREPO "*"CC=cc -fstack-protector-strong"* ]]
  if grep -q _FORTIFY_SOURCE <<<"$(cc -O2 -dM -E - </dev/null)"; then
    [[ "$output" != *"_FORTIFY_SOURCE"* ]]
  else
    [ "$(grep -c -- -D_FORTIFY_SOURCE=2 <<<"$output")" -eq 2 ]
  fi
}

# Whatever compiler this host has.
@test "FORTIFY_SOURCE is added when the compiler doesn't set it, and only then" {
  local probe='[ "$*" = "-O2 -dM -E -" ] || { echo "cc $*"; exit 1; }'

  run_build_client "cc() { $probe; echo '#define __OPTIMIZE__ 1'; }"
  [[ "${lines[1]}" == *" CPPFLAGS=-fstack-protector-strong -D_FORTIFY_SOURCE=2 "* ]]
  [[ "${lines[2]}" == *"CC=cc -fstack-protector-strong -D_FORTIFY_SOURCE=2" ]]

  run_build_client "cc() { $probe; echo '#define _FORTIFY_SOURCE 3'; }"
  [[ "$output" != *"_FORTIFY_SOURCE"* ]]
}
