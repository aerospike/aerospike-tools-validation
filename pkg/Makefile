# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Builds the asvalidation packages from bin/asvalidation:
#   make -C pkg deb      dpkg-deb, for Debian and Ubuntu
#   make -C pkg rpm      rpmbuild, for EL and Amazon Linux
#   make -C pkg osx-pkg  pkgbuild, for macOS: unsigned, for local development
#                        only, and never released
# dpkg-deb and rpmbuild rather than fpm: rpmbuild adds the libraries the
# binary loads, OpenSSL's among them, to the rpm's Requires, which fpm doesn't
# by default. For the deb, dpkg-shlibdeps names the packages of those libraries,
# with the oldest version of each that has the symbols the binary uses.

# Variables required for this Makefile
PKG_DIR = $(shell dirname $(realpath $(firstword $(MAKEFILE_LIST))))
BIN = $(PKG_DIR)/../bin/asvalidation
BUILD_DIR = $(PKG_DIR)/build
STAGE_DIR = $(BUILD_DIR)/root
TARGET_DIR = $(PKG_DIR)/../target/packages
# Package variables
BUILD_DISTRO ?= $(shell $(PKG_DIR)/../.github/bin/os_version.sh)
# Packages up to 2.3.0 were named asvalidation. deb/control and
# rpm/asvalidation.spec replace that package, so apt and dnf swap it out
# instead of installing both.
NAME = aerospike-asvalidation
# Same source as the binary's version (top-level Makefile). CI passes
# VERSION=<BUILD_VERSION> on the command line to both.
VERSION := $(shell $(PKG_DIR)/../build/version -v)
ARCH = $(shell uname -m)
# dpkg and rpm spell architectures differently: dpkg wants amd64/arm64
# where uname and rpm say x86_64/aarch64. macOS uname -m already reports
# arm64 -- the dpkg spelling, but not rpm's.
DEB_ARCH = $(patsubst aarch64,arm64,$(patsubst x86_64,amd64,$(ARCH)))
RPM_ARCH = $(patsubst arm64,aarch64,$(ARCH))
# Package names never carry the "rcN" pre-release tag: rcN becomes the package
# iteration, so 2.3.0-rc2 packages as version 2.3.0 iteration 2.
PKG_RELEASE_SH = $(PKG_DIR)/../.github/bin/pkg_release.sh
PKG_VERSION := $(shell $(PKG_RELEASE_SH) '$(VERSION)' version)
ITERATION := $(or $(ITERATION),$(shell $(PKG_RELEASE_SH) '$(VERSION)' iteration))
# For names with no iteration field of their own (macOS .pkg).
RELEASE := $(PKG_VERSION)-$(ITERATION)
# rpm Version forbids '-'.
RPM_VERSION := $(subst -,_,$(PKG_VERSION))
# The deb revision embeds the distro per Debian convention
# (e.g. 2.3.0-1debian12); the rpm Release gets it as the dist tag (1.el9).
DEB_ITERATION := $(ITERATION)$(BUILD_DISTRO)
DEB_FILE = $(TARGET_DIR)/$(NAME)_$(PKG_VERSION)-$(DEB_ITERATION)_$(DEB_ARCH).deb
RPM_FILE = $(TARGET_DIR)/$(NAME)-$(RPM_VERSION)-$(ITERATION).$(BUILD_DISTRO).$(RPM_ARCH).rpm
RPM_TOP = $(BUILD_DIR)/rpm
DEB_DEPS = $(BUILD_DIR)/deb
# pkgbuild --version rejects hyphens and underscores; collapse both to dots
# (2.3.0-1 -> 2.3.0.1). This is the version *inside* the pkg only; the file
# name below keeps the canonical hyphenated RELEASE.
MAC_VERSION := $(subst _,.,$(subst -,.,$(RELEASE)))
MAC_ROOT = $(BUILD_DIR)/mac-root
PKG_ID = com.aerospike.asvalidation
# The macOS package, aerospike-asvalidation-<version>-<iteration>-macos-<arch>.pkg,
# runs on the macOS it was built on and later.
MAC_PKG = $(TARGET_DIR)/$(NAME)-$(RELEASE)-macos-$(ARCH).pkg


.PHONY: deb
deb: prep
	install -d $(STAGE_DIR)/DEBIAN
	# dpkg-shlibdeps wants a source package's control file, but takes nothing from it.
	install -d $(DEB_DEPS)/debian
	printf 'Source: $(NAME)\n\nPackage: $(NAME)\nArchitecture: any\n' >$(DEB_DEPS)/debian/control
	cd $(DEB_DEPS) && dpkg-shlibdeps -O -e$(STAGE_DIR)/opt/aerospike/bin/asvalidation >depends
	depends=$$(sed -n 's/^shlibs:Depends=//p' $(DEB_DEPS)/depends); \
	[ -n "$$depends" ] || { echo "ERROR: dpkg-shlibdeps found no dependencies" >&2; exit 1; }; \
	sed -e 's/@VERSION@/$(PKG_VERSION)-$(DEB_ITERATION)/' -e 's/@ARCH@/$(DEB_ARCH)/' \
		-e "s/@DEPENDS@/$$depends/" $(PKG_DIR)/deb/control > $(STAGE_DIR)/DEBIAN/control
	dpkg-deb --root-owner-group -Z xz --build $(STAGE_DIR) $(DEB_FILE)

.PHONY: rpm
rpm: prep
	rm -rf $(RPM_TOP)
	install -d $(RPM_TOP)
	sed -e 's/@VERSION@/$(RPM_VERSION)/' -e 's/@RELEASE@/$(ITERATION)/' \
		$(PKG_DIR)/rpm/asvalidation.spec > $(RPM_TOP)/asvalidation.spec
	rpmbuild -bb --target $(RPM_ARCH) \
		--define '_topdir $(RPM_TOP)' \
		--define '_stagedir $(STAGE_DIR)' \
		--define 'dist .$(BUILD_DISTRO)' \
		$(RPM_TOP)/asvalidation.spec
	mv $(RPM_TOP)/RPMS/$(RPM_ARCH)/$(NAME)-$(RPM_VERSION)-$(ITERATION).$(BUILD_DISTRO).$(RPM_ARCH).rpm $(RPM_FILE)

# PKG_VERSION, ITERATION and BUILD_DISTRO all come from $(shell ...), which
# yields the empty string on failure without failing the build; unguarded, an
# empty one ships aerospike-asvalidation_-<distro>_<arch>.deb past every later check.
.PHONY: check-version
check-version:
	@test -n '$(VERSION)' \
		|| { echo "ERROR: VERSION is empty -- build/version failed and none was passed; refusing to build an unversioned package" >&2; exit 1; }
	@test -n '$(PKG_VERSION)' \
		|| { echo "ERROR: empty package version -- $(PKG_RELEASE_SH) failed for VERSION='$(VERSION)'" >&2; exit 1; }
	@test -n '$(ITERATION)' \
		|| { echo "ERROR: empty package iteration -- $(PKG_RELEASE_SH) failed for VERSION='$(VERSION)'" >&2; exit 1; }
	@test -n '$(BUILD_DISTRO)' \
		|| { echo "ERROR: empty BUILD_DISTRO -- os_version.sh failed and none was passed" >&2; exit 1; }

.PHONY: prep
prep: check-version
	install -d $(TARGET_DIR)
	rm -rf $(STAGE_DIR)
	install -d $(STAGE_DIR)/opt/aerospike/bin
	install -pm 755 $(BIN) $(STAGE_DIR)/opt/aerospike/bin
	install -d $(STAGE_DIR)/usr/bin
	ln -sf /opt/aerospike/bin/asvalidation $(STAGE_DIR)/usr/bin/asvalidation
	# The licenses of asvalidation and of the code built into it, in the file
	# Debian names copyright, which images that drop other docs keep.
	install -d $(STAGE_DIR)/usr/share/doc/$(NAME)
	{ printf 'asvalidation is licensed under the Apache License 2.0, and so are the Aerospike\n' && \
	  printf 'libraries it includes: the C client (aerospike-client-c), aerospike-common,\n' && \
	  printf 'aerospike-mod-lua and the Secret Agent client (secret-agent-client-c). It also\n' && \
	  printf 'includes tomlc99, jansson, Lua and libyaml, each licensed under the MIT License.\n\n' && \
	  cat $(PKG_DIR)/../LICENSE && \
	  printf '\n\ntomlc99, in src/toml:\n\n' && cat $(PKG_DIR)/../LICENSE-TOML && \
	  printf '\n\njansson, in modules/jansson:\n\n' && cat $(PKG_DIR)/../LICENSE-JANSSON && \
	  printf '\n\nLua, in the C client:\n\n' && cat $(PKG_DIR)/../LICENSE-LUA && \
	  printf '\n\nlibyaml:\n\n' && cat $(PKG_DIR)/../LICENSE-LIBYAML; } \
		>$(STAGE_DIR)/usr/share/doc/$(NAME)/copyright
	chmod 644 $(STAGE_DIR)/usr/share/doc/$(NAME)/copyright

# Staging for macOS installer: install to /usr/local/aerospike/bin with symlink at /usr/local/bin.
.PHONY: prep-mac
prep-mac: check-version
	@echo '$(ARCH)' | grep -qE '^(arm64|x86_64)$$' \
		|| { echo "ERROR: architecture token is '$(ARCH)', not arm64 or x86_64 -- uname -m failed; refusing to build a misnamed pkg" >&2; exit 1; }
	install -d $(TARGET_DIR)
	rm -rf $(MAC_ROOT)
	install -d $(MAC_ROOT)/usr/local/aerospike/bin
	install -d $(MAC_ROOT)/usr/local/bin
	install -pm 755 $(BIN) $(MAC_ROOT)/usr/local/aerospike/bin/asvalidation
	ln -sf ../aerospike/bin/asvalidation $(MAC_ROOT)/usr/local/bin/asvalidation

.PHONY: osx-pkg
osx-pkg: prep-mac
	pkgbuild \
		--root $(MAC_ROOT) \
		--identifier $(PKG_ID) \
		--version $(MAC_VERSION) \
		--install-location / \
		--scripts $(PKG_DIR)/mac-scripts \
		$(MAC_PKG)
	@echo "Built $(abspath $(MAC_PKG))"
	@echo "Install it with: sudo installer -pkg $(abspath $(MAC_PKG)) -target /"

.PHONY: clean
clean:
	rm -rf $(TARGET_DIR)
	rm -rf $(BUILD_DIR)

print-% : ; @echo $($*)
