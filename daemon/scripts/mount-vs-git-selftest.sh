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

# Checks mount-vs-git.sh on a small Git repository: an export of the commit
# matches; changed bytes, a flipped executable bit, a retargeted symlink, an
# extra file and a missing file are each reported by path.
#
# Usage: mount-vs-git-selftest.sh

set -euo pipefail
script=$(dirname "$0")/mount-vs-git.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git() {
  command git -C "$work/repo" -c user.name=test -c user.email=test@example.com "$@"
}
mkdir -p "$work/repo/dir"
command git init -q "$work/repo"
printf 'one\n' > "$work/repo/a.txt"
printf '#!/bin/sh\n' > "$work/repo/run.sh"
chmod +x "$work/repo/run.sh"
printf 'two\n' > "$work/repo/dir/b.txt"
printf 'lead\n' > "$work/repo/  lead.txt"
printf 'nl\n' > "$work/repo/new
line.txt"
ln -s a.txt "$work/repo/link"
git add -A
git commit -q -m fixture
commit=$(git rev-parse HEAD)

fresh_export() {
  rm -rf "$work/mount"
  mkdir "$work/mount"
  git archive "$commit" | tar -x -C "$work/mount"
}

failures=0
fail() {
  echo "SELFTEST FAILED: $1"
  failures=$((failures + 1))
}

fresh_export
if ! output=$("$script" "$work/repo/.git" "$commit" "$work/mount"); then
  fail "an exact export should match: $output"
fi

fresh_export
printf 'onE\n' > "$work/mount/a.txt"
chmod -x "$work/mount/run.sh"
ln -sfn dir/b.txt "$work/mount/link"
printf 'extra\n' > "$work/mount/dir/extra.txt"
rm "$work/mount/dir/b.txt"
status=0
output=$("$script" "$work/repo/.git" "$commit" "$work/mount") || status=$?
[ "$status" -eq 1 ] || fail "a changed export should exit 1, not $status"
for expected in \
  "DIFFERS: a.txt: content differs" \
  "DIFFERS: run.sh: not executable in the mount" \
  "DIFFERS: link: symlink target differs" \
  "DIFFERS: dir/extra.txt: in the mount but not in the commit" \
  "DIFFERS: dir/b.txt: not a regular file in the mount" \
  "FAILED: 5 differences"; do
  grep -qF "$expected" <<< "$output" || fail "missing \"$expected\" in: $output"
done

# More differences: unreadable files are reported and the run goes on;
# paths are reported as they are.
fresh_export
chmod 000 "$work/mount/a.txt"
printf 'Lead\n' > "$work/mount/  lead.txt"
status=0
output=$("$script" "$work/repo/.git" "$commit" "$work/mount") || status=$?
chmod 644 "$work/mount/a.txt"
[ "$status" -eq 1 ] || fail "an unreadable file should exit 1, not $status: $output"
for expected in \
  "DIFFERS: a.txt: cannot be read" \
  "DIFFERS:   lead.txt: content differs" \
  "FAILED: 2 differences"; do
  grep -qF "$expected" <<< "$output" || fail "missing \"$expected\" in: $output"
done

# Usage errors exit 2.
status=0
"$script" > /dev/null 2>&1 || status=$?
[ "$status" -eq 2 ] || fail "no arguments should exit 2, not $status"
status=0
"$script" --time-read > /dev/null 2>&1 || status=$?
[ "$status" -eq 2 ] || fail "--time-read without a file should exit 2, not $status"

# A timing of a file that can't be read is a failure, not a time.
fresh_export
status=0
output=$("$script" --strict --time-read missing.txt "$work/repo/.git" "$commit" "$work/mount") || status=$?
[ "$status" -eq 1 ] || fail "a failed timing with --strict should exit 1, not $status"
grep -qF "TIME: read of missing.txt, cold: FAILED" <<< "$output" || fail "missing the failed timing in: $output"

if [ "$failures" -eq 0 ]; then
  echo "mount-vs-git.sh selftest passed"
else
  exit 1
fi
