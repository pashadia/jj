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

# Linux dev environment for the acceptance tests, for machines without Linux
# FUSE (for example macOS with Docker Desktop).
#
# Usage: acceptance/docker/dev.sh <command> [args...]
#   image             build the image
#   bins              build jj-server, its CLI, jjfsd, jj-daemon and the fork's
#                     jj from the pinned checkouts into the bins volume
#   test [args...]    run the acceptance tests (extra args go to nextest)
#   smoke             run jj-vfs's scripts/e2e-smoke.sh against the built bins
#   shell             interactive shell with the same mounts and environment
#
# `bins` records the jj-daemon commit it built in the bins volume
# (jj-daemon.rev, from `jj` in FORK_DAEMON_DIR: @, or @- when @ is empty),
# and `test` passes it to the tests as JJ_DAEMON_REV.
#
# The pinned checkouts are mounted read-only. Cargo's registry cache, each
# repository's target directory and the built binaries live in named Docker
# volumes (prefix jj-acceptance-); remove them with `docker volume rm` when
# done. Each repository has its own target volume: never share one. A
# target volume records the commit it was built from (built-from); `bins`
# cleans the repository's own packages there when the checkout's commit
# differs, so that no build script's output from another commit survives.
# Local edits in a checkout give it a new commit, so they clean too. Two
# `bins` runs at once take turns, and `test` waits for a running `bins`
# (flock on /bins/.lock: exclusive in `bins`, shared in `test`).

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
HARNESS_DIR=${HARNESS_DIR:-$(cd "$SCRIPT_DIR/../.." && pwd)}
PROJECT_DIR=${PROJECT_DIR:-$(cd "$HARNESS_DIR/../.." && pwd)}
# Pinned checkouts: jj-daemon and the fork's jj, jjfsd, jj-server.
FORK_DAEMON_DIR=${FORK_DAEMON_DIR:-$PROJECT_DIR/jj/acceptance-daemon-pin}
JJ_VFS_DIR=${JJ_VFS_DIR:-$PROJECT_DIR/jj-vfs/acceptance-harness}
JJ_SERVER_DIR=${JJ_SERVER_DIR:-$PROJECT_DIR/jj-commit-cloud/acceptance-harness}
# The JSON-lines report of `test` goes here on the host.
REPORT_DIR=${REPORT_DIR:-$HARNESS_DIR/target/acceptance}

IMAGE=${IMAGE:-jj-acceptance-dev}
VOLUME_PREFIX=${VOLUME_PREFIX:-jj-acceptance}
CARGO_JOBS=${CARGO_JOBS:-}

die() {
  echo "dev.sh: $*" >&2
  exit 2
}

# FUSE inside the container. /dev/fuse and CAP_SYS_ADMIN are needed for the
# mount(2) that fusermount3 does; apparmor=unconfined is for hosts where
# Docker's default AppArmor profile denies mount (Ubuntu); Docker Desktop's VM
# has no AppArmor, where it is a no-op.
FUSE_ARGS=(--device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor=unconfined)

BINS_ENV=(
  -e JJ_SERVER_BIN=/bins/jj-server
  -e JJ_SERVER_CLI_BIN=/bins/jj-server-cli
  -e JJ_DAEMON_BIN=/bins/jj-daemon
  -e JJFSD_BIN=/bins/jjfsd
  -e JJ_BIN=/bins/jj
)

check_dir() {
  [[ -f "$1/Cargo.toml" ]] || die "$1 is not a Cargo workspace (set $2)"
}

# The acceptance crate's package name, from its Cargo.toml.
acceptance_crate() {
  if [[ -n "${ACCEPTANCE_CRATE:-}" ]]; then
    echo "$ACCEPTANCE_CRATE"
    return
  fi
  local manifest=$HARNESS_DIR/acceptance/Cargo.toml
  [[ -f "$manifest" ]] || die "$manifest is missing (or set ACCEPTANCE_CRATE)"
  sed -n 's/^name *= *"\(.*\)"/\1/p' "$manifest" | head -n 1
}

run() {
  local tty=()
  [[ -t 0 && -t 1 ]] && tty=(-it)
  docker run --rm --init ${tty[@]+"${tty[@]}"} \
    -v "$VOLUME_PREFIX-cargo-home:/cache/cargo" \
    ${CARGO_JOBS:+-e CARGO_BUILD_JOBS="$CARGO_JOBS"} \
    "$@"
}

# Makes the test user own the named volumes. Docker gives a new volume the
# owner of its mount point in the image, but a volume first created by another
# image or by `docker volume create` is owned by root.
own_volumes() {
  local args=() volume
  for volume in "$@"; do
    args+=(-v "$VOLUME_PREFIX-$volume:/v/$volume")
  done
  docker run --rm --user root "${args[@]}" "$IMAGE" \
    bash -c 'chown "$(stat -c %u:%g /home/dev)" /v/*'
}

cmd_image() {
  docker build \
    --build-arg USER_UID="$(id -u)" \
    --build-arg USER_GID="$(id -u)" \
    -t "$IMAGE" "$SCRIPT_DIR"
}

# The commit checkout $1 holds (@, or @- when @ is empty), or nothing if jj
# cannot tell. jj snapshots the working copy first, so local changes give @
# another commit id than the pin.
source_commit() {
  command -v jj > /dev/null || return 0
  jj -R "$1" log --no-graph -r @ \
    -T 'if(empty, parents.map(|c| c.commit_id()).join(","), commit_id)' 2> /dev/null || true
}

# Warns on stderr when the commit of checkout $1 is unknown ($2 empty).
warn_unknown_commit() {
  if [[ -z $2 ]]; then
    echo "cannot tell the commit of $1; its own packages are cleaned and rebuilt on" \
      "every bins run" >&2
  fi
}

cmd_bins() {
  check_dir "$JJ_SERVER_DIR" JJ_SERVER_DIR
  check_dir "$JJ_VFS_DIR" JJ_VFS_DIR
  check_dir "$FORK_DAEMON_DIR" FORK_DAEMON_DIR
  local daemon_rev server_rev vfs_rev
  daemon_rev=$(source_commit "$FORK_DAEMON_DIR")
  server_rev=$(source_commit "$JJ_SERVER_DIR")
  vfs_rev=$(source_commit "$JJ_VFS_DIR")
  warn_unknown_commit "$FORK_DAEMON_DIR" "$daemon_rev"
  warn_unknown_commit "$JJ_SERVER_DIR" "$server_rev"
  warn_unknown_commit "$JJ_VFS_DIR" "$vfs_rev"
  own_volumes cargo-home target-server target-vfs target-fork bins
  # --locked: the lockfiles are committed, and the sources are read-only, so
  # cargo could not update them anyway.
  run \
    -v "$JJ_SERVER_DIR:/src/jj-server:ro" \
    -v "$JJ_VFS_DIR:/src/jj-vfs:ro" \
    -v "$FORK_DAEMON_DIR:/src/fork:ro" \
    -v "$VOLUME_PREFIX-target-server:/target/server" \
    -v "$VOLUME_PREFIX-target-vfs:/target/vfs" \
    -v "$VOLUME_PREFIX-target-fork:/target/fork" \
    -v "$VOLUME_PREFIX-bins:/bins" \
    -e DAEMON_REV="$daemon_rev" \
    -e SERVER_REV="$server_rev" \
    -e VFS_REV="$vfs_rev" \
    "$IMAGE" bash -euo pipefail -c '
      # One bins run at a time: the clean, build, stamp and copy below
      # share the target and bins volumes.
      exec 9> /bins/.lock
      flock 9
      step() { echo "== $* ($(date +%T))"; }
      # A target volume outlives the checkout it was built from. Cargo
      # reruns a build script only when a file it watches is newer than its
      # last run, so after a move to an older commit the volume can keep
      # generated code (protobuf) from another commit. When the commit
      # differs from the one the volume was last built from (or is
      # unknown), clean the packages of the workspace itself; dependencies,
      # the bulk of the build, stay.
      clean_if_moved() { # source, target dir, commit
        local stamp=$2/built-from
        if [[ -n $3 && -f $stamp && $(< "$stamp") == "$3" ]]; then
          return
        fi
        local packages
        packages=$(cargo metadata --locked --no-deps --format-version 1 \
          --manifest-path "$1/Cargo.toml" |
          python3 -c "import json, sys; print(\" \".join(\"-p \" + p[\"name\"] for p in json.load(sys.stdin)[\"packages\"]))")
        echo "$1: clean its packages: built from ${3:-an unknown commit} now"
        rm -f "$stamp"
        # cargo clean refuses a target dir without this tag, which cargo
        # writes only into a target dir it creates; a volume exists already.
        if [[ ! -f $2/CACHEDIR.TAG ]]; then
          printf "%s\n" "Signature: 8a477f597d28d172789f06886806bc55" \
            "# This file is a cache directory tag created by cargo." \
            "# For information about cache directory tags see https://bford.info/cachedir/" \
            > "$2/CACHEDIR.TAG"
        fi
        # shellcheck disable=SC2086
        cargo clean --manifest-path "$1/Cargo.toml" --target-dir "$2" $packages
      }
      built_from() { # target dir, commit
        if [[ -n $2 ]]; then echo "$2" > "$1/built-from"; fi
      }
      step "jj-server and its CLI"
      clean_if_moved /src/jj-server /target/server "$SERVER_REV"
      cargo build --locked --manifest-path /src/jj-server/Cargo.toml \
        --target-dir /target/server -p jj-server --bin jj-server -p cli --bin jj
      built_from /target/server "$SERVER_REV"
      step "jjfsd"
      clean_if_moved /src/jj-vfs /target/vfs "$VFS_REV"
      cargo build --locked --manifest-path /src/jj-vfs/Cargo.toml \
        --target-dir /target/vfs -p jjfsd
      built_from /target/vfs "$VFS_REV"
      step "jj-daemon and the fork jj"
      clean_if_moved /src/fork /target/fork "$DAEMON_REV"
      cargo build --locked --manifest-path /src/fork/Cargo.toml \
        --target-dir /target/fork -p jj-daemon -p jj-cli --bin jj --bin jj-daemon
      built_from /target/fork "$DAEMON_REV"
      step "copy to /bins"
      install -m 0755 /target/server/debug/jj-server /bins/jj-server
      install -m 0755 /target/server/debug/jj /bins/jj-server-cli
      install -m 0755 /target/vfs/debug/jjfsd /bins/jjfsd
      install -m 0755 /target/fork/debug/jj-daemon /bins/jj-daemon
      install -m 0755 /target/fork/debug/jj /bins/jj
      if [[ $DAEMON_REV =~ ^[0-9a-f]{40}$ ]]; then
        echo "$DAEMON_REV" > /bins/jj-daemon.rev
      else
        rm -f /bins/jj-daemon.rev
      fi
      ls -l /bins
    '
}

# Mounts and environment shared by `test` and `shell`.
harness_args() {
  mkdir -p "$REPORT_DIR"
  HARNESS_ARGS=(
    "${FUSE_ARGS[@]}"
    -v "$HARNESS_DIR:/work"
    -v "$REPORT_DIR:/report"
    -v "$JJ_VFS_DIR:/src/jj-vfs:ro"
    -v "$VOLUME_PREFIX-target-harness:/target/harness"
    -v "$VOLUME_PREFIX-bins:/bins:ro"
    -e CARGO_TARGET_DIR=/target/harness
    -e JJ_VFS_REQUIRE_E2E=1
    -e JJ_ACCEPTANCE_REPORT=/report/report.jsonl
    "${BINS_ENV[@]}"
    -w /work
  )
}

cmd_test() {
  local crate
  crate=$(acceptance_crate)
  own_volumes cargo-home target-harness
  harness_args
  : > "$REPORT_DIR/report.jsonl"
  # A shared lock on /bins/.lock, which `bins` holds exclusively while it
  # builds: the tests wait for a running `bins`, and `bins` for running
  # tests. /bins is read-only here, so the file is opened for reading, and
  # without it (bins built by an older dev.sh) there is no lock. The shell
  # holds the lock; the tests get no copy of the descriptor, so a process a
  # test leaves behind cannot hold it. The redirection `9<&-` also keeps
  # bash from exec'ing nextest as its last command, which would hand the
  # lock to nextest and to any child it leaves. With `--init`, `docker
  # stop` signals this bash, not nextest.
  run "${HARNESS_ARGS[@]}" "$IMAGE" bash -c \
    'if [[ -f /bins/.lock ]]; then exec 9< /bins/.lock; flock -s 9; fi
     if [[ -f /bins/jj-daemon.rev ]]; then export JJ_DAEMON_REV=$(cat /bins/jj-daemon.rev); fi
     "$@" 9<&-' bash cargo nextest run --profile acceptance -p "$crate" "$@"
  echo "report: $REPORT_DIR/report.jsonl"
}

cmd_shell() {
  own_volumes cargo-home target-harness
  harness_args
  run "${HARNESS_ARGS[@]}" \
    -v "$JJ_SERVER_DIR:/src/jj-server:ro" \
    -v "$FORK_DAEMON_DIR:/src/fork:ro" \
    "$IMAGE" bash "$@"
}

cmd_smoke() {
  check_dir "$JJ_VFS_DIR" JJ_VFS_DIR
  run "${FUSE_ARGS[@]}" \
    -v "$JJ_VFS_DIR:/src/jj-vfs:ro" \
    -v "$VOLUME_PREFIX-bins:/bins:ro" \
    -e JJ_DAEMON_BIN=/bins/jj-daemon \
    -e JJ_BIN=/bins/jj \
    -e JJFSD_BIN=/bins/jjfsd \
    ${KEEP:+-e KEEP="$KEEP"} \
    "$IMAGE" bash /src/jj-vfs/scripts/e2e-smoke.sh "$@"
}

main() {
  [[ $# -ge 1 ]] || die "usage: $0 image|bins|test|smoke|shell [args...]"
  local command=$1
  shift
  case "$command" in
    image) cmd_image "$@" ;;
    bins) cmd_bins "$@" ;;
    test) cmd_test "$@" ;;
    smoke) cmd_smoke "$@" ;;
    shell) cmd_shell "$@" ;;
    *) die "unknown command: $command" ;;
  esac
}

main "$@"
