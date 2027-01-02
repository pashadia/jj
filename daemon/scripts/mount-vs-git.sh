#!/usr/bin/env bash
# Copyright 2026 The Jujutsu Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Compares a mount (or any directory) with a Git commit, without a checkout:
#
# - every file has the commit's bytes (its `git hash-object` is the blob id)
#   and the commit's executable bit;
# - every symlink has the commit's target;
# - the mount has no other files or symlinks, and none is missing;
# - a submodule may show as a directory (jj-daemon shows an empty one), never
#   as a file.
# - a file the mount can't read is reported, and the comparison goes on.
#
# With --time-read FILE and --time-list DIR (paths relative to the mount),
# it first times a full read of FILE and `ls -l` of DIR, twice each, before
# the comparison reads anything. The first of each should be cold: restart
# jj-daemon and jjfsd before the run. Limits: FILE read under 3 s; DIR
# listing under 1 s cold and 50 ms warm. A missed limit, or a read or listing
# that fails, is reported; with --strict it also fails the run.
#
# Needs GNU find, sort and comm (`-printf`, `-z`).
#
# Usage: mount-vs-git.sh [--strict] [--time-read FILE] [--time-list DIR]
#          GIT_DIR COMMIT MOUNT
# Exits 0 if everything matches, 1 on a difference or (with --strict) a
# missed limit, 2 on a usage error.

set -euo pipefail
# Decimal points and byte order, whatever the user's locale.
export LC_ALL=C

usage() {
  sed -n 's/^# Usage: /Usage: /p; s/^#          /         /p' "$0" | head -2 >&2
  exit 2
}

strict=false
time_read=
time_list=
while [ $# -gt 0 ]; do
  case $1 in
    --strict) strict=true; shift ;;
    --time-read) [ $# -ge 2 ] || usage; time_read=$2; shift 2 ;;
    --time-list) [ $# -ge 2 ] || usage; time_list=$2; shift 2 ;;
    --) shift; break ;;
    -*) echo "unknown option $1" >&2; exit 2 ;;
    *) break ;;
  esac
done
[ $# -eq 3 ] || usage
git_dir=$1 commit=$2 mount=${3%/}
git() { command git --git-dir "$git_dir" "$@"; }

# Timings, before the comparison reads anything.
missed=0
TIMEFORMAT=%R
# The seconds a command takes, or FAILED if it fails.
seconds() {
  local took
  if took=$( { time "$@" > /dev/null 2>&1; } 2>&1 ); then
    echo "$took"
  else
    echo FAILED
  fi
}
check() {
  local what=$1 took=$2 limit=$3
  if [ "$took" = FAILED ]; then
    echo "TIME: $what: FAILED"
    missed=$((missed + 1))
  elif awk -v t="$took" -v l="$limit" 'BEGIN { exit !(t < l) }'; then
    echo "TIME: $what: $took s (limit $limit s)"
  else
    echo "TIME: $what: $took s, OVER the limit of $limit s"
    missed=$((missed + 1))
  fi
}
if [ -n "$time_read" ]; then
  check "read of $time_read, cold" "$(seconds cat "$mount/$time_read")" 3
  check "read of $time_read, warm" "$(seconds cat "$mount/$time_read")" 3
fi
if [ -n "$time_list" ]; then
  check "ls -l $time_list, cold" "$(seconds ls -l "$mount/$time_list")" 1
  check "ls -l $time_list, warm" "$(seconds ls -l "$mount/$time_list")" 0.05
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
differences=0
differ() {
  echo "DIFFERS: $1: $2"
  differences=$((differences + 1))
}

# Compares the content of the mount's `path` with blob `want`.
hash_one() {
  local path=$1 want=$2 got
  if got=$(git hash-object --no-filters -- "$mount/$path" 2> /dev/null); then
    if [ "$got" != "$want" ]; then
      differ "$path" "content differs (mount: $got, commit: $want)"
    fi
  else
    differ "$path" "cannot be read"
  fi
}

# The commit's files and symlinks: mode, id and path, NUL-separated.
git ls-tree -r -z --full-tree "$commit" > "$work/tree"

: > "$work/expected-paths"
# Files whose content is hashed in one `git hash-object`, which takes paths
# one per line.
batch_paths=()
batch_ids=()
while IFS= read -r -d '' line; do
  meta=${line%%$'\t'*}
  path=${line#*$'\t'}
  read -r mode _type id <<< "$meta"
  case $mode in
    100644 | 100755)
      printf '%s\0' "$path" >> "$work/expected-paths"
      if [ -L "$mount/$path" ] || [ ! -f "$mount/$path" ]; then
        differ "$path" "not a regular file in the mount"
        continue
      fi
      if [ "$mode" = 100755 ] && [ ! -x "$mount/$path" ]; then
        differ "$path" "not executable in the mount"
      elif [ "$mode" = 100644 ] && [ -x "$mount/$path" ]; then
        differ "$path" "executable in the mount"
      fi
      if [ ! -r "$mount/$path" ]; then
        differ "$path" "cannot be read"
      elif [[ $path == *$'\n'* ]]; then
        hash_one "$path" "$id"
      else
        batch_paths+=("$path")
        batch_ids+=("$id")
      fi
      ;;
    120000)
      printf '%s\0' "$path" >> "$work/expected-paths"
      if [ ! -L "$mount/$path" ]; then
        differ "$path" "not a symlink in the mount"
        continue
      fi
      target_id=$(readlink -n "$mount/$path" | git hash-object --stdin)
      if [ "$target_id" != "$id" ]; then
        differ "$path" "symlink target differs (mount: $(readlink -n "$mount/$path"))"
      fi
      ;;
    160000)
      if [ -e "$mount/$path" ] && [ ! -d "$mount/$path" ]; then
        differ "$path" "submodule shows as a file in the mount"
      fi
      ;;
  esac
done < "$work/tree"

if [ "${#batch_paths[@]}" -gt 0 ]; then
  if got=$(printf '%s\n' "${batch_paths[@]/#/"$mount/"}" |
    git hash-object --no-filters --stdin-paths 2> /dev/null); then
    mapfile -t got_ids <<< "$got"
    for i in "${!batch_paths[@]}"; do
      if [ "${got_ids[$i]}" != "${batch_ids[$i]}" ]; then
        differ "${batch_paths[$i]}" \
          "content differs (mount: ${got_ids[$i]}, commit: ${batch_ids[$i]})"
      fi
    done
  else
    # A file failed to read (an I/O error from the mount): hash them one by
    # one, to report each.
    for i in "${!batch_paths[@]}"; do
      hash_one "${batch_paths[$i]}" "${batch_ids[$i]}"
    done
  fi
fi

# Files and symlinks in the mount that the commit doesn't have.
(cd "$mount" && find . -path ./.jj -prune -o \( -type f -o -type l \) -printf '%P\0') |
  sort -z > "$work/mount-paths"
sort -z "$work/expected-paths" > "$work/expected-sorted"
while IFS= read -r -d '' path; do
  differ "$path" "in the mount but not in the commit"
done < <(comm -z -23 "$work/mount-paths" "$work/expected-sorted")

expected_count=$(tr -cd '\0' < "$work/expected-sorted" | wc -c)
if [ "$differences" -eq 0 ]; then
  echo "OK: the mount matches $commit ($expected_count files and symlinks)"
else
  echo "FAILED: $differences differences from $commit"
fi

if [ "$differences" -ne 0 ] || { $strict && [ "$missed" -ne 0 ]; }; then
  exit 1
fi
