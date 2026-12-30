#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Post-install smoke tests, run against an INSTALLED asvalidation.
# Version assertions and EXPECTED_VERSION: see version_lib.sh.
# EXPECTED_PKG, deb or rpm, is what asvalidation was installed from. Without it,
# the package tests skip when there's no package.

setup() {
  REPO_ROOT="$(cd "$BATS_TEST_DIRNAME/../../.." && pwd)"
  VERSION_FILE="$REPO_ROOT/VERSION"
  load "$BATS_TEST_DIRNAME/version_lib.sh"
}

@test "can run asvalidation" {
  run asvalidation --usage
  [ "$status" -eq 0 ]
}

@test "asvalidation reports version" {
  run asvalidation --version
  [ "$status" -eq 0 ]
}

@test "asvalidation reports the version from the VERSION file" {
  local expected
  expected="$(expected_version "$VERSION_FILE")"

  run asvalidation --version
  [ "$status" -eq 0 ]
  echo "expected (from $expected):"
  expected_version_lines "$expected"
  echo "reported:"
  echo "$output"
  assert_version_output "$output" "$expected"
}

# Prints deb or rpm, or nothing when asvalidation wasn't installed from either,
# as with the Docker image's shim.
installed_with() {
  if command -v dpkg-query >/dev/null && dpkg-query -W aerospike-asvalidation >/dev/null 2>&1; then
    echo deb
  elif command -v rpm >/dev/null && rpm -q aerospike-asvalidation >/dev/null 2>&1; then
    echo rpm
  fi
}

# Skips the test when asvalidation wasn't installed from a package, but only if
# the caller didn't say that it was. Set but empty is an error, as with
# EXPECTED_VERSION: a workflow expression that came to nothing.
need_package() {
  local installed
  installed="$(installed_with)"

  if [ -z "${EXPECTED_PKG+set}" ]; then
    [ -n "$installed" ] || skip "not installed from a deb or rpm"
    return 0
  fi
  case "$EXPECTED_PKG" in
    deb | rpm) ;;
    *)
      echo "EXPECTED_PKG is '$EXPECTED_PKG', not deb or rpm"
      return 1
      ;;
  esac
  if [ "$installed" != "$EXPECTED_PKG" ]; then
    echo "expected an installed $EXPECTED_PKG of aerospike-asvalidation, found: ${installed:-none}"
    return 1
  fi
}

# The OpenSSL and zlib libraries asvalidation loads: "<soname> <path>" lines.
loaded_libraries() {
  ldd "$(readlink -f "$(command -v asvalidation)")" |
    awk '$1 ~ /^lib(ssl|crypto|z)\.so/ { print $1, $3 }'
}

# The package a file belongs to. With a merged /usr, dpkg may know the file by
# either path.
owning_package() {
  local file
  file="$(readlink -f "$1")"
  case "$(installed_with)" in
    deb) { dpkg-query -S "$file" || dpkg-query -S "${file#/usr}"; } 2>/dev/null | cut -d: -f1 ;;
    rpm) rpm -qf --qf '%{NAME}\n' "$file" ;;
  esac
}

# The packages that asvalidation's package depends on, one a line. An rpm
# requires libraries, so each is resolved to the package that provides it.
declared_packages() {
  case "$(installed_with)" in
    deb) dpkg-query -W -f='${Depends}' aerospike-asvalidation | tr ',|' '\n\n' |
      sed -E 's/\(.*\)//; s/^ +//; s/ +$//' ;;
    rpm) rpm -q --requires aerospike-asvalidation | grep '^lib' | sort -u |
      while read -r lib; do rpm -q --whatprovides --qf '%{NAME}\n' "$lib"; done ;;
  esac
}

@test "asvalidation loads the host's OpenSSL and zlib, and its package declares them" {
  need_package

  local loaded declared lib path owner
  loaded="$(loaded_libraries)"
  declared="$(declared_packages)"
  echo "loaded: $loaded"
  echo "declared: $declared"
  grep -q '^libssl\.so' <<<"$loaded"
  grep -q '^libcrypto\.so' <<<"$loaded"
  grep -q '^libz\.so' <<<"$loaded"

  while read -r lib path; do
    owner="$(owning_package "$path")"
    echo "$lib comes from ${owner:-no package}"
    [ -n "$owner" ]
    [ "$owner" != aerospike-asvalidation ]
    grep -qxF "$owner" <<<"$declared"
  done <<<"$loaded"
}

# Otherwise the package installs on an older release, where asvalidation can't
# start. An rpm requires each glibc symbol version by name, so this is for debs.
@test "the deb requires the glibc version that asvalidation needs" {
  need_package
  [ "$(installed_with)" = deb ] || skip "not installed from a deb"

  local needs declares
  needs="$(grep -aoE 'GLIBC_2\.[0-9]+' "$(readlink -f "$(command -v asvalidation)")" |
    sort -Vu | tail -1)"
  declares="$(dpkg-query -W -f='${Depends}' aerospike-asvalidation |
    sed -nE 's/.*libc6 \(>= ([0-9.]+)\).*/\1/p')"
  echo "needs ${needs:-no glibc version}, declares ${declares:-none}"
  [ -n "$needs" ]
  [ -n "$declares" ]
  dpkg --compare-versions "$declares" ge "${needs#GLIBC_}"
}

# In FIPS mode rpm can't compute MD5, so a package with MD5 file digests can't be
# installed on a host in that mode. 8 is SHA-256.
@test "the rpm's file digests are SHA-256" {
  need_package
  [ "$(installed_with)" = rpm ] || skip "not installed from an rpm"

  run rpm -q --qf '%{FILEDIGESTALGO}' aerospike-asvalidation
  echo "file digest algorithm: $output"
  [ "$status" -eq 0 ]
  [ "$output" = 8 ]
}
