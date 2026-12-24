ROOT := ../../../..
PROFILE ?= debug
# Prefer Debian-installed libraries when both packages are present; override
# with USE_INSTALLED_LIBS=0 to test the libraries built from this checkout.
INSTALLED_SR3RS := $(firstword $(wildcard /usr/bin/sr3rs))
INSTALLED_SHIM := $(firstword $(wildcard /usr/lib/libsr3rs_shim.so))
INSTALLED_POST := $(firstword $(wildcard /usr/lib/libsr3rs_post.so))
USE_INSTALLED_LIBS ?= auto
ifeq ($(USE_INSTALLED_LIBS),auto)
ifneq ($(and $(INSTALLED_SHIM),$(INSTALLED_POST)),)
USE_INSTALLED_LIBS := 1
else
USE_INSTALLED_LIBS := 0
endif
endif

ifeq ($(USE_INSTALLED_LIBS),1)
ifeq ($(and $(INSTALLED_SHIM),$(INSTALLED_POST)),)
$(error USE_INSTALLED_LIBS=1 requires /usr/lib/libsr3rs_shim.so and libsr3rs_post.so)
endif
SHIM := $(INSTALLED_SHIM)
else
SHIM := $(abspath $(ROOT)/target/$(PROFILE)/libsr3rs_shim.so)
export LD_LIBRARY_PATH := $(abspath $(ROOT)/target/$(PROFILE))$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
endif

VERSION := 0.1.0
LEGACY_SHIM := libsr3shim.so.$(VERSION)
# Use the installed CLI only together with the installed libraries; otherwise
# keep the default source-build behavior.
BUILD_SR3RS_CLI ?= auto
ifeq ($(BUILD_SR3RS_CLI),auto)
ifeq ($(USE_INSTALLED_LIBS),1)
ifneq ($(INSTALLED_SR3RS),)
BUILD_SR3RS_CLI := 0
else
BUILD_SR3RS_CLI := 1
endif
else
BUILD_SR3RS_CLI := 1
endif
endif
ifeq ($(BUILD_SR3RS_CLI),1)
export PATH := $(abspath $(ROOT)/target/$(PROFILE)):$(PATH)
endif

.NOTPARALLEL: test_shim

.PHONY: build test_shim test_shim_post test_shim_copy_strip test_shim_copy_strip_slash \
	test_shim_copy_flatten \
	test_shim_copy_mirror test_shim_copy_mirror_sftp test_shim_copy_baseDir \
	test_shim_race_conditions clean

build:
ifeq ($(BUILD_SR3RS_CLI),1)
	cd $(ROOT) && cargo build -p sr3rs --bin sr3rs
endif
ifeq ($(USE_INSTALLED_LIBS),0)
	cd $(ROOT) && cargo build -p sr3rs-post -p sr3rs-shim --lib
endif
	ln -sfn $(SHIM) $(LEGACY_SHIM)
	$(CC) -o call_remove call_remove.c

test_shim_post: build
	./run_test.sh shim_post.sh

test_shim_copy_strip: build
	./run_test.sh shim_copy_strip.sh

test_shim_copy_strip_slash: build
	./run_test.sh shim_copy_strip_slash.sh

test_shim_copy_flatten: build
	./run_test.sh shim_copy_flatten.sh

test_shim_copy_mirror: build
	./run_test.sh shim_copy_mirror.sh

test_shim_copy_mirror_sftp: build
	./run_test.sh shim_copy_mirror_sftp.sh

test_shim_copy_baseDir: build
	./run_test.sh shim_copy_baseDir.sh

test_shim_race_conditions: build
	./run_test.sh shim_test_race_conditions.sh

test_shim: test_shim_post test_shim_copy_strip test_shim_copy_strip_slash \
	test_shim_copy_mirror test_shim_copy_mirror_sftp test_shim_copy_baseDir \
	test_shim_race_conditions

clean:
	rm -rf shim_dirA shim_dirB shim_dirC *.log *.rust.log $(LEGACY_SHIM)
