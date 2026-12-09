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

# Linux dev and test image for the acceptance tests: builds jj-server, jjfsd,
# jj-daemon and the fork's jj, and runs the tests and the jj-vfs smoke script
# against FUSE as a non-root user. Driven by `dev.sh` next to this file.

FROM debian:bookworm-slim

# fuse3 installs /usr/bin/fusermount3 setuid root; the check below fails the
# build if that ever changes, because the tests mount as a non-root user.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential ca-certificates clang cmake curl fuse3 git libfuse3-dev \
        mold pkg-config procps protobuf-compiler psmisc python3 \
    && rm -rf /var/lib/apt/lists/* \
    && test -u "$(command -v fusermount3)"

# Each ARG is declared just before the layer that uses it, so changing one
# does not invalidate the layers above it.
ARG RUST_VERSION=1.97.1
# RUSTUP_TOOLCHAIN overrides jj-server's rust-toolchain.toml (channel =
# "stable"), which would otherwise make rustup download the current stable.
ENV RUSTUP_HOME=/usr/local/rustup \
    PATH=/usr/local/cargo/bin:$PATH \
    RUSTUP_TOOLCHAIN=${RUST_VERSION}
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
        | CARGO_HOME=/usr/local/cargo sh -s -- -y --no-modify-path \
            --profile minimal --default-toolchain "${RUST_VERSION}" \
    && rm -rf /usr/local/cargo/registry /usr/local/cargo/git \
    && chmod -R a+rX /usr/local/rustup /usr/local/cargo \
    && rustc --version

ARG TARGETARCH
# A release of cargo-nextest, or "latest".
ARG NEXTEST_VERSION=0.9.152
RUN case "${TARGETARCH}" in arm64) platform=linux-arm ;; *) platform=linux ;; esac \
    && curl -sSfL "https://get.nexte.st/${NEXTEST_VERSION}/${platform}" \
        | tar -xz -C /usr/local/cargo/bin \
    && cargo nextest --version

ARG USER_UID=1000
ARG USER_GID=1000
# Mount points for the named volumes exist in the image, owned by the test
# user, so Docker initialises each new volume with that ownership.
RUN groupadd --gid "${USER_GID}" dev 2> /dev/null || true \
    && useradd --uid "${USER_UID}" --gid "${USER_GID}" --create-home --shell /bin/bash dev \
    && mkdir -p /cache/cargo /bins /work /src \
        /target/server /target/vfs /target/fork /target/harness \
    && chown "${USER_UID}:${USER_GID}" /cache/cargo /bins /target/*

ENV CARGO_HOME=/cache/cargo \
    CARGO_INCREMENTAL=0 \
    CARGO_PROFILE_DEV_DEBUG=0 \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-Clink-arg=-fuse-ld=mold" \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-Clink-arg=-fuse-ld=mold"

USER dev
WORKDIR /home/dev
