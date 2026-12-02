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

# A playground for jj on a local jj-daemon (no Commit Cloud server): sets up
# a repository with some history, two clients of it (client-a and
# client-b), starts jj-daemon, and opens a shell in client-a to try jj in.
# Leaving the shell stops jj-daemon.
#
# Usage: daemon/demo/playground.sh
#
# Environment:
#   PLAYGROUND_DIR=...  where the playground lives (default:
#                       /tmp/jj-playground; it is rebuilt on every run)
#   SKIP_BUILD=1        don't build jj and jj-daemon first
#   CARGO_TARGET_DIR    where the built binaries are, as for cargo
set -euo pipefail

CHECKOUT=$(cd "$(dirname "$0")/../.." && pwd)
TARGET=${CARGO_TARGET_DIR:-$CHECKOUT/target}/debug
DIR=${PLAYGROUND_DIR:-/tmp/jj-playground}
MARKER=.jj-playground

# The playground is rebuilt on every run: don't wipe a directory that isn't
# one.
if [[ -e $DIR && ! -e $DIR/$MARKER ]]; then
  echo "$DIR exists and isn't a playground; set PLAYGROUND_DIR to another directory" >&2
  exit 1
fi

if [[ ${SKIP_BUILD:-} != 1 ]]; then
  echo "Building jj and jj-daemon (the first build takes a few minutes)..."
  (cd "$CHECKOUT" && cargo build -q -p jj-cli -p jj-daemon --bin jj --bin jj-daemon)
fi
for bin in jj jj-daemon; do
  if [[ ! -x $TARGET/$bin ]]; then
    echo "$TARGET/$bin is missing: build it, or run without SKIP_BUILD=1" >&2
    exit 1
  fi
done

rm -rf "$DIR"
mkdir -p "$DIR/bin" "$DIR/run" "$DIR/state"
touch "$DIR/$MARKER"
: >"$DIR/config.toml"

# Everything the shell needs, also used here to set the playground up.
cat >"$DIR/env.sh" <<EOF
# The playground's environment: this checkout's jj and jj-daemon come
# first, with a fixed identity and an empty user config.
export PLAYGROUND=$(printf %q "$DIR")
export PATH=$(printf %q "$TARGET"):\$PLAYGROUND/bin:\$PATH
export JJ_CONFIG=\$PLAYGROUND/config.toml
export JJ_USER="Playground User" JJ_EMAIL=user@example.com
SOCKET=\$PLAYGROUND/run/daemon.sock
REGISTRY=\$PLAYGROUND/state/workspaces.toml

daemon-start() {
  if daemon-running; then
    echo "jj-daemon is already running"
    return
  fi
  rm -f "\$SOCKET"
  jj-daemon serve --socket "\$SOCKET" --registry "\$REGISTRY" \\
    >>"\$PLAYGROUND/daemon.log" 2>&1 </dev/null &
  echo \$! >"\$PLAYGROUND/run/daemon.pid"
  disown 2>/dev/null || true
  local i
  for ((i = 0; i < 100; i++)); do
    if [[ -S \$SOCKET ]]; then
      echo "jj-daemon is running"
      return
    fi
    sleep 0.05
  done
  echo "jj-daemon didn't start; see \$PLAYGROUND/daemon.log" >&2
  return 1
}

daemon-stop() {
  local pid
  pid=\$(cat "\$PLAYGROUND/run/daemon.pid" 2>/dev/null) || true
  if [[ -n \$pid ]] && kill "\$pid" 2>/dev/null; then
    while kill -0 "\$pid" 2>/dev/null; do sleep 0.05; done
    echo "jj-daemon stopped"
  fi
  rm -f "\$PLAYGROUND/run/daemon.pid"
}

daemon-running() {
  local pid
  pid=\$(cat "\$PLAYGROUND/run/daemon.pid" 2>/dev/null) && kill -0 "\$pid" 2>/dev/null
}

# Stops jj-daemon and starts it again after \${1:-5} seconds, in the
# background: run a jj command meanwhile to see it wait.
daemon-restart() {
  daemon-stop
  ( sleep "\${1:-5}"; daemon-start >/dev/null ) &
  disown 2>/dev/null || true
  echo "jj-daemon starts again in \${1:-5} seconds"
}
EOF

cat >"$DIR/help.txt" <<'EOF'
This shell is a playground for jj on jj-daemon. jj-daemon serves the
repository in `backing` to two clients, client-a and client-b: two people,
or two machines, sharing one repository. A client's directory holds only
`.jj`; jj sends every command to jj-daemon.

Supported in a client: jj log, status, op log, file show, new, describe,
version. Other commands say they aren't supported in jj-daemon workspaces
yet. Outside the clients jj is stock jj.

Things to try:
  jj log                           in client-a, then in ../client-b
  jj new main -m "my change"       in one client, then `jj log` in the other
  jj describe                      opens your $EDITOR, as stock jj does
  jj op log                        both clients' operations
  jj version                       jj's version, and jj-daemon's

  daemon-restart [SECONDS]         stop jj-daemon, start it again later; run
                                   jj meanwhile, and it waits
  daemon-stop, daemon-start        jj without jj-daemon gives a clear error
                                   after a few seconds
  tour                             the guided Demo 2 in a separate directory
  playground-help                  this text

jj-daemon's log is in $PLAYGROUND/daemon.log. `exit` leaves the
playground and stops jj-daemon.
EOF

cat >"$DIR/bashrc" <<EOF
source $(printf %q "$DIR/env.sh")
playground-help() { sed "s|\\\$PLAYGROUND|\$PLAYGROUND|" "\$PLAYGROUND/help.txt"; }
tour() {
  ( unset JJ_CONFIG JJ_USER JJ_EMAIL
    DEMO_DIR=\$PLAYGROUND/tour SKIP_BUILD=1 DEMO_PAUSE=1 \\
      CARGO_TARGET_DIR=$(printf %q "$(dirname "$TARGET")") \\
      $(printf %q "$CHECKOUT/daemon/demo/demo2.sh") )
}
PS1='\[\e[1m\](jj-playground)\[\e[0m\] \W\$ '
cd "\$PLAYGROUND/client-a"
playground-help
echo
EOF

# shellcheck source=/dev/null
source "$DIR/env.sh"
trap daemon-stop EXIT

cd "$DIR"
# The repository jj-daemon serves, with some history. Each client needs a
# jj workspace of its own on jj-daemon's side, as each stock jj workspace
# has its own @: they are named after the clients, a and b.
{
  jj git init --no-colocate backing
  cd backing
  jj workspace rename a
  printf '# Demo project\n' >README.md
  jj commit -m "Add README"
  mkdir -p src
  printf 'fn main() {\n    println!("hello");\n}\n' >src/main.rs
  jj commit -m "Add main.rs"
  jj bookmark create main -r @-
  jj workspace add --name b ../backing-b
  cd ..
} >/dev/null 2>&1
daemon-start >/dev/null
for client in a b; do
  jj-daemon workspace add "client-$client" --backing "backing${client/a/}" \
    --repository-id playground --workspace-name "$client" \
    --socket "$SOCKET" --registry "$REGISTRY" >/dev/null
done

bash --rcfile "$DIR/bashrc" -i || true
