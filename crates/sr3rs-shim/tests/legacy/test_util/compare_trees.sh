#!/bin/bash

# check for file differences
cd shim_dirA
find -H . -type f | xargs -d '\n' md5sum >../dirA.sums
cd ../shim_dirB
find -H . -type f | xargs -d '\n' md5sum >../dirB.sums
cd ..

diffs="`diff dirA.sums dirB.sums| wc -l`"


# Compare symlinks by their path within each tree and normalized destination.
# Resolve relative targets from the link's parent. Targets inside either tree
# are mapped to the same logical @TREE path; external targets stay absolute.
rootA="$(cd shim_dirA && pwd -P)" || exit 1
rootB="$(cd shim_dirB && pwd -P)" || exit 1

normalize_link_target() {
	local root="$1"
	local rel_link="$2"
	local target
	local resolved

	target="$(readlink -- "$root/$rel_link")" || return 1
	if [[ "$target" != /* ]]; then
		target="$root/$(dirname -- "$rel_link")/$target"
	fi
	resolved="$(realpath -m -- "$target")" || return 1

	case "$resolved" in
		"$root")
			printf '@TREE\n'
			;;
		"$root"/*)
			printf '@TREE/%s\n' "${resolved#"$root"/}"
			;;
		*)
			printf '@EXTERNAL/%s\n' "$resolved"
			;;
	esac
}

mapfile -d '' -t linksA < <(find "$rootA" -type l -printf '%P\0' | sort -z)
mapfile -d '' -t linksB < <(find "$rootB" -type l -printf '%P\0' | sort -z)

linkdiffs=0
for rel_link in "${linksA[@]}"; do
	if [[ ! -L "$rootB/$rel_link" ]]; then
		if [[ $check_links == true ]]; then
			printf 'Missing symlink in shim_dirB: %s\n' "$rel_link"
		fi
		linkdiffs=$((linkdiffs + 1))
		continue
	fi

	if ! targetA="$(normalize_link_target "$rootA" "$rel_link")" ||
		! targetB="$(normalize_link_target "$rootB" "$rel_link")"; then
		if [[ $check_links == true ]]; then
			printf 'Unable to normalize symlink target: %s\n' "$rel_link"
		fi
		linkdiffs=$((linkdiffs + 1))
		continue
	fi
	if [[ "$targetA" != "$targetB" ]]; then
		if [[ $check_links == true ]]; then
			printf 'Symlink target differs: %s (A: %s, B: %s)\n' \
				"$rel_link" "$targetA" "$targetB"
		fi
		linkdiffs=$((linkdiffs + 1))
	fi
done

for rel_link in "${linksB[@]}"; do
	if [[ ! -L "$rootA/$rel_link" ]]; then
		if [[ $check_links == true ]]; then
			printf 'Missing symlink in shim_dirA: %s\n' "$rel_link"
		fi
		linkdiffs=$((linkdiffs + 1))
	fi
done

# check for directory differences (missing dirs, extra dirs, etc.)
dir_diffs="$(diff -q --no-dereference -r shim_dirA shim_dirB)"
diff_result=$?
# Link targets are checked above after normalizing tree-local paths.
dir_diffs="$(printf '%s\n' "$dir_diffs" | grep -v '^Symbolic links .* differ$')"
if [[ $diff_result -gt 1 ]]; then
	dir_diffs_result=$diff_result
elif [[ -n "$dir_diffs" ]]; then
	dir_diffs_result=1
else
	dir_diffs_result=0
fi
if [ "${dir_diffs_result}" -ne 0 ]; then
	dir_diffs_msg="and these other differences: ${dir_diffs/$'\n'/, }"
fi


# report result with links
if [[ $check_links == true ]]; then

	if [ "${diffs}" -eq 0 ] && [ "${dir_diffs_result}" -eq 0 ] && [ "${linkdiffs}" -eq 0 ]; then
		echo "RESULT: Good! trees links the same: $(wc -l dirA.sums) files and ${#linksA[@]} links mirrored"
	else
		echo "RESULT: BAD tree differences in $diffs files, and $linkdiffs links ${dir_diffs_msg}"
	fi

# report result without links
else

	if [ "${diffs}" -eq 0 ] && [ "${dir_diffs_result}" -eq 0 ] && [ "${linkdiffs}" -eq 0 ]; then
		echo "RESULT: Good! trees the same: $(wc -l dirA.sums) files mirrored"
	else
		echo "RESULT: BAD trees have $diffs file differences and $linkdiffs link differences ${dir_diffs_msg}"
	fi
fi
