#
# Aerospike Backup/Restore
#
# Copyright (c) 2008-2026 Aerospike, Inc. All rights reserved.
#
# Permission is hereby granted, free of charge, to any person obtaining a copy of
# this software and associated documentation files (the "Software"), to deal in
# the Software without restriction, including without limitation the rights to
# use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
# of the Software, and to permit persons to whom the Software is furnished to do
# so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
#

# make e2e-images builds nothing, so it doesn't need the C client.
ifneq ($(MAKECMDGOALS),e2e-images)
ifndef CLIENTREPO
$(error Please set the CLIENTREPO environment variable)
endif
endif

OS := $(shell uname -s)
ARCH := $(shell uname -m)
PLATFORM := $(OS)-$(ARCH)

VERSION := $(shell build/version -v)
ifeq ($(VERSION),)
$(error build/version could not read the VERSION file)
endif

CC := cc

# src/flags.c is only preprocessed: no file is written to /tmp or run.
DWARF := $(shell $(CC) -E -P src/flags.c)
# Ubuntu's compiler sets _FORTIFY_SOURCE, to 3, at -O2 by itself, and a -D
# would lower it to 2.
FORTIFY := $(if $(findstring _FORTIFY_SOURCE,$(shell $(CC) -O2 -dM -E - \
		</dev/null 2>/dev/null)),,-D_FORTIFY_SOURCE=2)
CFLAGS := -std=gnu99 $(DWARF) -O2 -fno-common -fno-strict-aliasing \
		-Wall -Wextra -Wconversion -Wsign-conversion -Wmissing-declarations \
		-D_GNU_SOURCE -D_FILE_OFFSET_BITS=64 $(FORTIFY) -DMARCH_$(ARCH)

ifeq ($(OS), Linux)
  # Not every distro's compiler turns these on by itself. build_package.sh
  # checks the binary for them.
  CFLAGS += -pthread -fPIE -fstack-protector-strong -Wa,--noexecstack
endif

ifeq ($(ARCH), x86_64)
  CFLAGS += -march=nocona
endif

ifeq ($(ARCH), aarch64)
  CFLAGS += -mcpu=neoverse-n1

  ifeq ($(OS), ubuntu18.04)
    CC =gcc-9
  endif
endif

LD := $(CC)
LDFLAGS := $(CFLAGS)

ifeq ($(OS), Linux)
  LDFLAGS += -pie -Wl,-z,relro,-z,now
endif

DIR_INC := include
DIR_SRC := src
DIR_OBJ := obj
DIR_BIN := bin
DIR_DOCS := docs
DIR_ENV := env
DIR_TOML := src/toml
# Submodules: the Aerospike Secret Agent's client, and the JSON library it uses.
DIR_SA := modules/secret-agent-client/src
DIR_JANSSON := modules/jansson

VERSION_STAMP := $(DIR_OBJ)/version.stamp

# Checked while parsing, not by mtime, which make 3.81 compares in whole seconds.
ifneq ($(shell cat $(VERSION_STAMP) 2>/dev/null),$(VERSION))
$(shell mkdir -p $(DIR_OBJ); rm -f $(DIR_OBJ)/backup.o $(DIR_OBJ)/backup.d; echo '$(VERSION)' > $(VERSION_STAMP))
endif

INCLUDES := -I$(DIR_INC)
INCLUDES += -I$(DIR_TOML)
INCLUDES += -I$(DIR_SA)/include
# The client's headers aren't held to this code's warnings.
INCLUDES += -isystem $(CLIENTREPO)/src/include
INCLUDES += -isystem $(CLIENTREPO)/modules/common/src/include
INCLUDES += -I/usr/local/opt/openssl/include

LIBRARIES := $(CLIENTREPO)/target/$(PLATFORM)/lib/libaerospike.a
LIBRARIES += -L/usr/local/lib
ifeq ($(OPENSSL_STATIC_PATH),)
  OPENSSL_LIBRARIES := -L/usr/local/opt/openssl/lib -lssl -lcrypto
else
  OPENSSL_LIBRARIES := $(OPENSSL_STATIC_PATH)/libssl.a $(OPENSSL_STATIC_PATH)/libcrypto.a
endif
LIBRARIES += $(OPENSSL_LIBRARIES)
LIBYAML_STATIC := $(firstword $(wildcard /usr/lib64/libyaml.a /usr/lib/$(ARCH)-linux-gnu/libyaml.a \
		/usr/lib/libyaml.a /opt/homebrew/lib/libyaml.a /usr/local/lib/libyaml.a))
YAML_LIBRARIES := $(or $(LIBYAML_STATIC),-lyaml)
LIBRARIES += $(YAML_LIBRARIES)
LIBRARIES += -lpthread
LIBRARIES += -lm
LIBRARIES += -lz

ifeq ($(OS), Linux)
LIBRARIES += -ldl -lrt
LIBRARIES += -L$(DIR_TOML) -Wl,-l,:libtoml.a
else
LIBRARIES += $(DIR_TOML)/libtoml.a
endif

src_to_obj = $(1:$(DIR_SRC)/%.c=$(DIR_OBJ)/%.o)
obj_to_dep = $(1:%.o=%.d)
src_to_lib =

BACKUP_INC := $(DIR_INC)/backup.h $(DIR_INC)/cdt_check.h $(DIR_INC)/cdt_walk.h $(DIR_INC)/shared.h $(DIR_INC)/utils.h $(DIR_INC)/msgpack_in.h $(DIR_INC)/vector_check.h $(DIR_INC)/vector_fix.h $(DIR_INC)/record_check.h $(DIR_INC)/report.h $(DIR_INC)/scan_plan.h $(DIR_INC)/lang_blob.h $(DIR_INC)/summary.h $(DIR_INC)/recheck.h $(DIR_INC)/textbuf.h $(DIR_INC)/password.h
BACKUP_SRC := $(DIR_SRC)/backup.c $(DIR_SRC)/cdt_check.c $(DIR_SRC)/cdt_walk.c $(DIR_SRC)/conf.c $(DIR_SRC)/utils.c $(DIR_SRC)/msgpack_in.c $(DIR_SRC)/vector_check.c $(DIR_SRC)/vector_fix.c $(DIR_SRC)/record_check.c $(DIR_SRC)/report.c $(DIR_SRC)/scan_plan.c $(DIR_SRC)/summary.c $(DIR_SRC)/recheck.c $(DIR_SRC)/textbuf.c $(DIR_SRC)/password.c
BACKUP_OBJ := $(call src_to_obj, $(BACKUP_SRC))
# Built here rather than by their own Makefiles, so they get the same flags and
# OpenSSL as the rest, and jansson needs no autotools. jansson is pinned at
# 52dfc3d, 2.13.1 and one change. NVD lists the disputed CVE-2020-36325
# against json_loads() through 2.13.1, a read past the end of input that isn't
# NUL-terminated, which the API forbids. It doesn't apply here: the Secret
# Agent client NUL-terminates the agent's reply before it parses it
# (sa_request_secret() and sa_parse_json() in sa_secrets.c).
SA_SRC := $(addprefix $(DIR_SA)/main/, sa_b64.c sa_client.c sa_logging.c \
		sa_secrets.c sa_socket.c sa_tls.c)
JANSSON_SRC := $(addprefix $(DIR_JANSSON)/src/, dump.c error.c hashtable.c \
		hashtable_seed.c load.c memory.c pack_unpack.c strbuffer.c strconv.c \
		utf.c value.c version.c)
MODULE_OBJ := $(SA_SRC:$(DIR_SA)/main/%.c=$(DIR_OBJ)/%.o) \
		$(JANSSON_SRC:$(DIR_JANSSON)/src/%.c=$(DIR_OBJ)/jansson_%.o)
BACKUP_DEP := $(call obj_to_dep, $(BACKUP_OBJ))

BACKUP := $(DIR_BIN)/asvalidation
TOML := $(DIR_TOML)/libtoml.a

INCS := $(BACKUP_INC)
SRCS := $(BACKUP_SRC)
OBJS := $(BACKUP_OBJ) $(MODULE_OBJ)
DEPS := $(BACKUP_DEP) $(call obj_to_dep, $(MODULE_OBJ))
BINS := $(TOML) $(BACKUP)

# sort removes duplicates
INCS := $(sort $(INCS))
SRCS := $(sort $(SRCS))
OBJS := $(sort $(OBJS))
DEPS := $(sort $(DEPS))

DIR_TEST := test/unit
DIR_TEST_BIN := $(DIR_BIN)/test

TEST_CFLAGS := -std=gnu99 -g -O1 -fno-omit-frame-pointer \
		-fsanitize=address,undefined -fno-sanitize-recover=all \
		-Wall -Wextra -Wconversion -Wsign-conversion -Wmissing-declarations \
		-D_GNU_SOURCE -pthread

TEST_INCLUDES := -I$(DIR_INC) -I$(DIR_TOML) \
		-isystem $(CLIENTREPO)/src/include \
		-isystem $(CLIENTREPO)/modules/common/src/include

TEST_LIBRARIES := $(CLIENTREPO)/target/$(PLATFORM)/lib/libaerospike.a \
		-L/usr/local/lib $(OPENSSL_LIBRARIES) $(YAML_LIBRARIES) -lpthread -lm -lz
ifeq ($(OS), Linux)
  TEST_LIBRARIES += -ldl -lrt
endif

TESTS := $(DIR_TEST_BIN)/test_cdt_walk $(DIR_TEST_BIN)/test_cdt_diff \
		$(DIR_TEST_BIN)/test_cdt_check $(DIR_TEST_BIN)/test_vector_check \
		$(DIR_TEST_BIN)/test_msgpack_in $(DIR_TEST_BIN)/test_record_check \
		$(DIR_TEST_BIN)/test_report $(DIR_TEST_BIN)/test_scan_plan \
		$(DIR_TEST_BIN)/test_hosts $(DIR_TEST_BIN)/test_sets \
		$(DIR_TEST_BIN)/test_summary $(DIR_TEST_BIN)/test_recheck \
		$(DIR_TEST_BIN)/test_password

E2E_CFLAGS := -std=gnu99 -g -O2 -fno-strict-aliasing -Wall -Wextra \
		-Wconversion -Wsign-conversion -Wmissing-declarations -D_GNU_SOURCE \
		-pthread

.PHONY: all clean test e2e e2e-fips e2e-images bench

all: $(BINS)

clean:
	$(MAKE) -C $(DIR_TOML) clean
	rm -f $(DEPS) $(OBJS) $(BINS) $(VERSION_STAMP)
	rm -rf $(DIR_TEST_BIN)
	if [ -d $(DIR_OBJ) ]; then rmdir $(DIR_OBJ); fi
	if [ -d $(DIR_BIN) ]; then rmdir $(DIR_BIN); fi
	if [ -d $(DIR_DOCS) ]; then rm -r $(DIR_DOCS); fi
	if [ -d $(DIR_ENV) ]; then rm -r $(DIR_ENV); fi

.PHONY: rpm deb osx-pkg
rpm deb osx-pkg:
	$(MAKE) -C pkg $@

$(DIR_DOCS): $(INCS) $(SRCS) README.md UPGRADING.md
	if [ ! -d $(DIR_DOCS) ]; then mkdir $(DIR_DOCS); fi
	doxygen doxyfile

$(DIR_OBJ):
	mkdir $(DIR_OBJ)

$(DIR_BIN):
	mkdir $(DIR_BIN)

# -MD, not -MMD: the client's headers come in through -isystem, and a change in
# them must rebuild these objects.
$(DIR_OBJ)/%.o: $(DIR_SRC)/%.c | $(DIR_OBJ)
	$(CC) $(CFLAGS) -MD -o $@ -c $(INCLUDES) $<

# The submodules' code isn't held to this code's warnings.
MODULE_CFLAGS = $(filter-out -Wextra -Wconversion -Wsign-conversion -Wmissing-declarations, $(CFLAGS)) \
		-Wno-format-truncation $(if $(filter Linux,$(OS)),-Wno-stringop-truncation) \
		-DHAVE_CONFIG_H -I$(DIR_SRC)/jansson -I$(DIR_JANSSON)/android \
		-I$(DIR_JANSSON)/src -I$(DIR_SA)/include -I/usr/local/opt/openssl/include

$(DIR_OBJ)/sa_%.o: $(DIR_SA)/main/sa_%.c | $(DIR_OBJ)
	$(CC) $(MODULE_CFLAGS) -MMD -o $@ -c $<

$(DIR_OBJ)/jansson_%.o: $(DIR_JANSSON)/src/%.c | $(DIR_OBJ)
	$(CC) $(MODULE_CFLAGS) -MMD -o $@ -c $<

$(DIR_OBJ)/password.o: | $(DIR_SA)/include/sa_client.h

# Only when they're missing.
$(DIR_SA)/include/sa_client.h $(SA_SRC) $(JANSSON_SRC):
	@echo "$@ is missing. Run: git submodule update --init" >&2; exit 1

$(DIR_OBJ)/backup.o: CFLAGS += -DTOOL_VERSION=\"$(VERSION)\"

test: all $(TESTS) $(DIR_TEST_BIN)/free_scan.so
	@for t in $(TESTS) $(DIR_TEST)/test_version.sh $(DIR_TEST)/test_makefile.sh $(DIR_TEST)/test_options.sh; do $$t || exit 1; done

$(DIR_TEST_BIN):
	mkdir -p $(DIR_TEST_BIN)

# test_options.sh preloads it to see that passwords are wiped before they're
# freed. It's empty but on Linux.
$(DIR_TEST_BIN)/free_scan.so: $(DIR_TEST)/free_scan.c | $(DIR_TEST_BIN)
	$(CC) -std=gnu99 -O1 -Wall -Wextra -shared -fPIC -o $@ $<

$(DIR_TEST_BIN)/test_cdt_walk: $(DIR_TEST)/test_cdt_walk.c $(DIR_TEST)/test_buf.h \
		$(DIR_SRC)/cdt_walk.c $(DIR_INC)/cdt_walk.h | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -I$(DIR_INC) -o $@ $(DIR_TEST)/test_cdt_walk.c \
		$(DIR_SRC)/cdt_walk.c

$(DIR_TEST_BIN)/test_vector_check: $(DIR_TEST)/test_vector_check.c \
		$(DIR_SRC)/vector_check.c $(DIR_INC)/vector_check.h | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -I$(DIR_INC) -o $@ $(DIR_TEST)/test_vector_check.c \
		$(DIR_SRC)/vector_check.c

$(DIR_TEST_BIN)/test_cdt_diff: $(DIR_TEST)/test_cdt_diff.c $(DIR_TEST)/test_buf.h \
		$(DIR_SRC)/cdt_walk.c $(DIR_SRC)/cdt_check.c $(DIR_SRC)/msgpack_in.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_cdt_diff.c $(DIR_SRC)/cdt_walk.c $(DIR_SRC)/cdt_check.c \
		$(DIR_SRC)/msgpack_in.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_cdt_check: $(DIR_TEST)/test_cdt_check.c $(DIR_SRC)/cdt_check.c \
		$(DIR_SRC)/msgpack_in.c $(INCS) | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_cdt_check.c $(DIR_SRC)/cdt_check.c $(DIR_SRC)/msgpack_in.c \
		$(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_record_check: $(DIR_TEST)/test_record_check.c \
		$(DIR_SRC)/record_check.c $(DIR_SRC)/cdt_check.c $(DIR_SRC)/cdt_walk.c \
		$(DIR_SRC)/msgpack_in.c $(DIR_SRC)/vector_check.c $(DIR_SRC)/vector_fix.c \
		$(DIR_SRC)/report.c $(DIR_SRC)/textbuf.c $(DIR_SRC)/utils.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_record_check.c $(DIR_SRC)/record_check.c \
		$(DIR_SRC)/cdt_check.c $(DIR_SRC)/cdt_walk.c $(DIR_SRC)/msgpack_in.c \
		$(DIR_SRC)/vector_check.c $(DIR_SRC)/vector_fix.c $(DIR_SRC)/report.c \
		$(DIR_SRC)/textbuf.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_report: $(DIR_TEST)/test_report.c $(DIR_SRC)/report.c \
		$(DIR_SRC)/textbuf.c $(DIR_SRC)/vector_check.c $(DIR_SRC)/utils.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_report.c $(DIR_SRC)/report.c $(DIR_SRC)/textbuf.c \
		$(DIR_SRC)/vector_check.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_summary: $(DIR_TEST)/test_summary.c $(DIR_SRC)/summary.c \
		$(DIR_SRC)/textbuf.c $(DIR_SRC)/vector_check.c $(DIR_SRC)/utils.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_summary.c $(DIR_SRC)/summary.c $(DIR_SRC)/textbuf.c \
		$(DIR_SRC)/vector_check.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_scan_plan: $(DIR_TEST)/test_scan_plan.c $(DIR_SRC)/scan_plan.c \
		$(DIR_INC)/scan_plan.h | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -I$(DIR_INC) -o $@ $(DIR_TEST)/test_scan_plan.c \
		$(DIR_SRC)/scan_plan.c

$(DIR_TEST_BIN)/test_hosts: $(DIR_TEST)/test_hosts.c $(DIR_SRC)/utils.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_hosts.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_sets: $(DIR_TEST)/test_sets.c $(DIR_SRC)/utils.c $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_sets.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

# RECHECK_MAX_RECS and RECHECK_BATCH are lowered so the test can reach them.
$(DIR_TEST_BIN)/test_recheck: $(DIR_TEST)/test_recheck.c $(DIR_SRC)/recheck.c \
		$(DIR_SRC)/report.c $(DIR_SRC)/textbuf.c $(DIR_SRC)/vector_check.c \
		$(DIR_SRC)/utils.c $(INCS) | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) \
		-DRECHECK_MAX_RECS=3u -DRECHECK_BATCH=2u -o $@ $(DIR_TEST)/test_recheck.c \
		$(DIR_SRC)/recheck.c $(DIR_SRC)/report.c $(DIR_SRC)/textbuf.c \
		$(DIR_SRC)/vector_check.c $(DIR_SRC)/utils.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_password: $(DIR_TEST)/test_password.c $(DIR_SRC)/password.c \
		$(DIR_SRC)/utils.c $(MODULE_OBJ) $(INCS) | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) \
		-isystem $(DIR_SA)/include -o $@ $(DIR_TEST)/test_password.c \
		$(DIR_SRC)/password.c $(DIR_SRC)/utils.c $(MODULE_OBJ) $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/test_msgpack_in: $(DIR_TEST)/test_msgpack_in.c \
		$(DIR_SRC)/msgpack_in.c $(INCS) | $(DIR_TEST_BIN)
	$(CC) $(TEST_CFLAGS) -fno-sanitize=alignment $(TEST_INCLUDES) -o $@ \
		$(DIR_TEST)/test_msgpack_in.c $(DIR_SRC)/msgpack_in.c $(TEST_LIBRARIES)

$(DIR_TEST_BIN)/bench_load: test/bench/load.c $(DIR_TEST)/test_buf.h | $(DIR_TEST_BIN)
	$(CC) $(E2E_CFLAGS) $(TEST_INCLUDES) -I$(DIR_TEST) -o $@ test/bench/load.c \
		$(TEST_LIBRARIES)

$(DIR_TEST_BIN)/gen_cdt: test/e2e/gen_cdt.c test/e2e/ref_walk.c test/e2e/ref_walk.h \
		| $(DIR_TEST_BIN)
	$(CC) $(E2E_CFLAGS) $(TEST_INCLUDES) -o $@ test/e2e/gen_cdt.c test/e2e/ref_walk.c \
		$(TEST_LIBRARIES)

GEN_VECTOR_SRC := test/e2e/gen_vector.c $(DIR_SRC)/record_check.c \
		$(DIR_SRC)/vector_fix.c $(DIR_SRC)/vector_check.c $(DIR_SRC)/cdt_walk.c \
		$(DIR_SRC)/cdt_check.c $(DIR_SRC)/msgpack_in.c $(DIR_SRC)/report.c \
		$(DIR_SRC)/textbuf.c $(DIR_SRC)/utils.c

$(DIR_TEST_BIN)/gen_vector: $(GEN_VECTOR_SRC) $(DIR_TEST)/test_buf.h $(INCS) \
		| $(DIR_TEST_BIN)
	$(CC) $(E2E_CFLAGS) $(TEST_INCLUDES) -o $@ \
		$(GEN_VECTOR_SRC) $(TEST_LIBRARIES)

# Needs docker and openssl; see test/e2e/run.sh, vector.sh, tls.sh and password.sh.
e2e: all $(DIR_TEST_BIN)/gen_cdt $(DIR_TEST_BIN)/gen_vector
	test/e2e/run.sh
	test/e2e/vector.sh
	test/e2e/tls.sh
	test/e2e/password.sh

# Checks an el9 rpm on OpenSSL in FIPS mode: make e2e-fips RPM=FILE
e2e-fips: $(DIR_TEST_BIN)/gen_vector
	test/e2e/fips.sh "$(RPM)"

# Lists the e2e server images with a newer release; see test/e2e/check_images.py.
e2e-images:
	python3 test/e2e/check_images.py

# Compares this tree's scan speed with a release's: make bench BENCH_ARGS="-b 2.4.0"
bench: all $(DIR_TEST_BIN)/bench_load
	test/bench/run.sh $(BENCH_ARGS)

$(BACKUP): $(BACKUP_OBJ) $(MODULE_OBJ) $(TOML) | $(DIR_BIN)
	$(CC) $(LDFLAGS) -o $(BACKUP) $(BACKUP_OBJ) $(MODULE_OBJ) $(LIBRARIES)

# Rebuilt when the parser changes, and asvalidation relinked with it.
$(TOML): $(DIR_TOML)/toml.c $(DIR_TOML)/toml.h
	$(MAKE) -C $(DIR_TOML)

-include $(DEPS)
-include $(RESTORE_DEP)

