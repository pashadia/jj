# Agent Instructions

Rules for agents working in this fork of [jj](https://github.com/jj-vcs/jj). The commands below are the ones the fork's required checks run in [fork-ci.yml](.github/workflows/fork-ci.yml); run them before pushing. The `test` and `server-tests` jobs are there too.

## Toolchain, Clippy and Fmt

* **Clippy:** `cargo +1.97.1 clippy --workspace --all-targets -- -D warnings`. Never run clippy on another toolchain.
* **Fmt:** `cargo +nightly fmt --all --check`. It needs nightly because [rustfmt.toml](rustfmt.toml) sets nightly-only options, as upstream jj does ([docs/contributing.md](docs/contributing.md)).
* **Docs:** `RUSTDOCFLAGS="--deny warnings" cargo +1.97.1 doc --workspace --no-deps`. This one is easy to break unnoticed.
* **Lockfile:** `cargo +1.97.1 update --workspace --locked`.
* **Where to run them:** these use rustup's `cargo +TOOLCHAIN`. The repository's dev shell gives nightly cargo and has no rustup on `PATH`, so run them outside it, or with rustup's own cargo (usually `~/.cargo/bin/cargo`). If `cargo +1.97.1` isn't available, say so and leave the check to CI; never substitute another toolchain.
* **Upstream's `ci.yml`** is disabled in the fork. It uses `cargo +stable clippy --all-features`; don't run that for fork PRs.

## Commits

* **No `Co-authored-by:` or other attribution trailer** in the fork's own commits: the Google CLA check blocks unsigned authors. Commits meant for upstream jj follow upstream's [AI_POLICY.md](AI_POLICY.md).
