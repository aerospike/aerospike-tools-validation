#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0

set -xeuo pipefail

# asvalidation links the distro's OpenSSL, so its packages use the host's
# OpenSSL, with the host's FIPS provider and security updates.
BUILD_DEPS_DEBIAN="build-essential make git ca-certificates binutils libssl-dev libyaml-dev zlib1g-dev"
BUILD_DEPS_REDHAT="gcc make git ca-certificates binutils openssl-devel zlib-devel rpm-build which tar gzip findutils"

# EL and Amazon Linux ship libyaml-devel without a static library (and UBI
# without libyaml-devel at all), so build one.
function build_libyaml_static() {
	local LIBYAML_VERSION="0.2.5"
	local LIBYAML_SHA256="c642ae9b75fee120b2d96c712538bd2cf283228d2337df2cf2988e3c02678ef4"
	pushd /tmp
	curl -fsSL --retry 3 "https://github.com/yaml/libyaml/releases/download/${LIBYAML_VERSION}/yaml-${LIBYAML_VERSION}.tar.gz" -o yaml.tar.gz
	echo "${LIBYAML_SHA256}  yaml.tar.gz" | sha256sum -c -
	tar -xzf yaml.tar.gz
	cd "yaml-${LIBYAML_VERSION}"
	# Ubuntu's compiler sets _FORTIFY_SOURCE at -O2 by itself (2 on 22.04, 3 from
	# 24.04), and a -D could lower it.
	local cflags="-O2 -fPIC -fstack-protector-strong"

	if ! cc -O2 -dM -E - </dev/null | grep -q _FORTIFY_SOURCE; then
		cflags+=" -D_FORTIFY_SOURCE=2"
	fi

	./configure --prefix=/usr --libdir=/usr/lib64 --enable-static --disable-shared CFLAGS="$cflags"
	make -j"$(nproc)"
	make install
	popd
	rm -rf "/tmp/yaml-${LIBYAML_VERSION}" /tmp/yaml.tar.gz
}

function install_deps_debian_like() {
	rm -rf /var/lib/apt/lists/*
	apt-get clean
	apt-get update -o Acquire::Retries=5
	apt-get install -y --no-install-recommends $BUILD_DEPS_DEBIAN "$@"
	apt-get clean
	rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*
}

function install_deps_redhat_like() {
	dnf clean all
	dnf -y install $BUILD_DEPS_REDHAT
	build_libyaml_static
	dnf clean all
}

function install_deps_debian12() {
	install_deps_debian_like
}

function install_deps_debian13() {
	install_deps_debian_like
}

function install_deps_ubuntu22.04() {
	install_deps_debian_like
}

function install_deps_ubuntu24.04() {
	install_deps_debian_like
}

function install_deps_ubuntu26.04() {
	# libterm-readline-perl-perl: provides Term::ReadLine so debconf can use
	# the Readline frontend instead of printing frontend-init warnings.
	install_deps_debian_like libterm-readline-perl-perl
}

function install_deps_el8() {
	install_deps_redhat_like
}

function install_deps_el9() {
	install_deps_redhat_like
}

function install_deps_el10() {
	install_deps_redhat_like
}

function install_deps_amzn2023() {
	install_deps_redhat_like
}
