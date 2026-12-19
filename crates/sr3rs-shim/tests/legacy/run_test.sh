#!/bin/sh
set -u

script="${1:?usage: run_test.sh shim_script.sh}"
case "$script" in
    shim_*.sh) ;;
    *) echo "not a shim regression script: $script" >&2; exit 2 ;;
esac

original_home="${HOME:?HOME must be set}"
test_home="$(mktemp -d "${TMPDIR:-/tmp}/sr3rs-shim-legacy.XXXXXX")"
cleanup() {
    rm -rf "$test_home"
}
trap cleanup EXIT HUP INT TERM

mkdir -p "$test_home/.config/sr3" "$test_home/.config/sr3rs"
if [ -d "$original_home/.config/sr3" ]; then
    cp -a "$original_home/.config/sr3/." "$test_home/.config/sr3/"
fi
if [ -f "$original_home/.config/sr3rs/credentials.conf" ]; then
    cp "$original_home/.config/sr3rs/credentials.conf" "$test_home/.config/sr3rs/"
elif [ -f "$original_home/.config/sr3/credentials.conf" ]; then
    cp "$original_home/.config/sr3/credentials.conf" "$test_home/.config/sr3rs/"
fi
export HOME="$test_home"
export XDG_CONFIG_HOME="$test_home/.config"
export XDG_CACHE_HOME="$test_home/.cache"
unset SR_POST_READS SR_POST_CONFIG SR_SHIMDEBUG LD_PRELOAD SYSTEM_SHIM_TEST

# A prior interrupted run may have left these fixture outputs behind.
for path in shim_dirA shim_dirB shim_dirC sub_dir1 sub_dir2 dirone dirthree dir_to_remove1 dir_test dir_test2; do
    if [ -e "$path" ] || [ -L "$path" ]; then
        rm -rf -- "$path"
    fi
done
rm -f -- hoho hihi haha hoohoo lovelylinkforu file_to_remove1 \
    file_to_delete 2nd_file_to_delete hard_link_to_hoho symlink_to_non_existent_place

test_name="local_post_rs_legacy_$$"
config_path="${HOME}/.config/sr3rs/post/${test_name}.conf"
state_path="${HOME}/.cache/sr3rs/post/${test_name}"
log="${script%.sh}.rust.log"

if [ -e "$config_path" ] || [ -e "$state_path" ]; then
    echo "refusing to reuse stale test state for $test_name" >&2
    exit 1
fi

export SR3RS_TEST_POST_CONFIG="$test_name"
echo "Running $script; detailed output: $log"
set +e
"./$script" >"$log" 2>&1
script_status=$?
python3 ./check_shim_test.py "$log"
check_status=$?
set -e

if [ "$check_status" -ne 0 ]; then
    exit "$check_status"
fi
exit 0
