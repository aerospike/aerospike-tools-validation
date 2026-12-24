# Copyright 2024 Aerospike
# SPDX-License-Identifier: Apache-2.0

Name: aerospike-asvalidation
Version: @VERSION@
Release: @RELEASE@%{?dist}
Summary: Aerospike Validation Tool
License: Apache-2.0 AND MIT
URL: https://github.com/aerospike/aerospike-tools-validation
Obsoletes: asvalidation
# rpmbuild adds the libraries the binary loads, OpenSSL's among them, to
# Requires.

# Package the binary as the top-level Makefile built it, as the old spec did:
# no strip, no debuginfo package.
%global debug_package %{nil}
%global __os_install_post %{nil}

# SHA-256 file digests, whatever the build system's default is. In FIPS mode rpm
# can't compute MD5, so on a host in that mode a package with MD5 digests stops
# with "Digest mismatch" (TOOLS-4825; TOOLS-4817 for aql).
%global _binary_filedigest_algorithm 8

%description
asvalidation validates, and optionally repairs, Complex Data Type (CDT) bins
in an Aerospike database.

%install
cp -a %{_stagedir}/. %{buildroot}/

%files
%defattr(-,root,root,-)
/opt/aerospike/bin/asvalidation
/usr/bin/asvalidation
%dir /usr/share/doc/aerospike-asvalidation
%license /usr/share/doc/aerospike-asvalidation/copyright
