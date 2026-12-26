#!/bin/sh
set -eu

: "${SR4P_TEST_POST_CONFIG:?run through run_test.sh}"
source_config="${HOME}/.config/sr4p/cpost/local_post.conf"
target_dir="${HOME}/.config/sr4p/post"
target_config="${target_dir}/${SR4P_TEST_POST_CONFIG}.conf"

if [ ! -f "$source_config" ]; then
    echo "missing legacy fixture config: $source_config" >&2
    exit 1
fi

mkdir -p "$target_dir"
if [ -e "$target_config" ]; then
    echo "refusing to overwrite existing test config: $target_config" >&2
    exit 1
fi
cp "$source_config" "$target_config"

# The copied C fixtures use realpathFilter against a local path. The Rust
# poster evaluates masks against the resolved message URL, so keep these
# interposer-operation tests focused on file/FD behavior by accepting the
# paths created by each script. URL-mask behavior is covered elsewhere.
python3 - "$target_config" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
lines = path.read_text().splitlines()
lines = [
    line for line in lines
    if not line.lstrip().startswith(("accept ", "reject "))
]
lines.append("accept .*")
path.write_text("\n".join(lines) + "\n")
PY
