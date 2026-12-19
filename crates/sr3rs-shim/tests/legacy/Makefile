ROOT := ../../../..
PROFILE ?= debug
SHIM := $(abspath $(ROOT)/target/$(PROFILE)/libsr3rs_shim.so)
VERSION := 0.1.0
LEGACY_SHIM := libsr3shim.so.$(VERSION)

.PHONY: build test_shim test_shim_post test_shim_copy_strip test_shim_copy_strip_slash \
	test_shim_copy_mirror test_shim_copy_mirror_sftp test_shim_copy_baseDir \
	test_shim_race_conditions clean

build:
	cd $(ROOT) && cargo build -p sr3rs-shim --lib
	ln -sfn $(SHIM) $(LEGACY_SHIM)

test_shim_post: build
	-./shim_post.sh >shim_post.log 2>&1
	python3 ./check_shim_test.py shim_post.log

test_shim_copy_strip: build
	-./shim_copy_strip.sh >shim_copy_strip.log 2>&1
	python3 ./check_shim_test.py shim_copy_strip.log

test_shim_copy_strip_slash: build
	-./shim_copy_strip_slash.sh >shim_copy_strip_slash.log 2>&1
	python3 ./check_shim_test.py shim_copy_strip_slash.log

test_shim_copy_mirror: build
	-./shim_copy_mirror.sh >shim_copy_mirror.log 2>&1
	python3 ./check_shim_test.py shim_copy_mirror.log

test_shim_copy_mirror_sftp: build
	-./shim_copy_mirror_sftp.sh >shim_copy_mirror_sftp.log 2>&1
	python3 ./check_shim_test.py shim_copy_mirror_sftp.log

test_shim_copy_baseDir: build
	-./shim_copy_baseDir.sh >shim_copy_baseDir.log 2>&1
	python3 ./check_shim_test.py shim_copy_baseDir.log

test_shim_race_conditions: build
	-./shim_test_race_conditions.sh >shim_test_race_conditions.log 2>&1
	python3 ./check_shim_test.py shim_test_race_conditions.log

test_shim: test_shim_post test_shim_copy_strip test_shim_copy_strip_slash \
	test_shim_copy_mirror test_shim_copy_mirror_sftp test_shim_copy_baseDir \
	test_shim_race_conditions

clean:
	rm -rf shim_dirA shim_dirB shim_dirC *.log $(LEGACY_SHIM)
