#!/usr/bin/env bats
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Post-install smoke tests, run against an INSTALLED asvalidation.
# Version assertions and EXPECTED_VERSION: see version_lib.sh.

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

# The OpenSSL libraries asvalidation loads: "<soname> <path>" lines.
loaded_openssl() {
  ldd "$(readlink -f "$(command -v asvalidation)")" |
    awk '$1 ~ /^lib(ssl|crypto)\.so/ { print $1, $3 }'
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

@test "asvalidation loads the host's OpenSSL, and its package declares it" {
  [ -n "$(installed_with)" ] || skip "not installed from a deb or rpm"

  local loaded declared lib path owner
  loaded="$(loaded_openssl)"
  declared="$(declared_packages)"
  echo "loaded: $loaded"
  echo "declared: $declared"
  grep -q '^libssl\.so' <<<"$loaded"
  grep -q '^libcrypto\.so' <<<"$loaded"

  while read -r lib path; do
    owner="$(owning_package "$path")"
    echo "$lib comes from ${owner:-no package}"
    [ -n "$owner" ]
    [ "$owner" != aerospike-asvalidation ]
    grep -qxF "$owner" <<<"$declared"
  done <<<"$loaded"
}

# In FIPS mode rpm can't compute MD5, so a package with MD5 file digests can't be
# installed on a host in that mode. 8 is SHA-256.
@test "the rpm's file digests are SHA-256" {
  [ "$(installed_with)" = rpm ] || skip "not installed from an rpm"

  run rpm -q --qf '%{FILEDIGESTALGO}' aerospike-asvalidation
  echo "file digest algorithm: $output"
  [ "$status" -eq 0 ]
  [ "$output" = 8 ]
}
