ROOT := ../../../..
PROFILE ?= debug
SHIM := $(abspath $(ROOT)/target/$(PROFILE)/libsr3rs_shim.so)
VERSION := 0.1.0
LEGACY_SHIM := libsr3shim.so.$(VERSION)
export LD_LIBRARY_PATH := $(abspath $(ROOT)/target/$(PROFILE))$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
export PATH := $(abspath $(ROOT)/target/$(PROFILE)):$(PATH)

.NOTPARALLEL: test_shim

.PHONY: build test_shim test_shim_post test_shim_copy_strip test_shim_copy_strip_slash \
	test_shim_copy_flatten \
	test_shim_copy_mirror test_shim_copy_mirror_sftp test_shim_copy_baseDir \
	test_shim_race_conditions clean

build:
	cd $(ROOT) && cargo build -p sr3rs --bin sr3rs
	cd $(ROOT) && cargo build -p sr3rs-post -p sr3rs-shim --lib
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
