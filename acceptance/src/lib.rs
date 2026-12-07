// Copyright 2026 The Jujutsu Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Acceptance tests for the fork's `jj`, jj-daemon, jjfsd and jj-server,
//! run as separate processes against a real FUSE mount. See
//! `acceptance/README.md`.
//!
//! The tests are in `tests/`, one file per flow, in one test binary
//! (`tests/runner.rs`). Without the binaries' environment variables every
//! test skips at once, so `cargo test --workspace` stays fast.

pub mod fixture;
pub mod grpc;
pub mod launch;
pub mod mount;
pub mod process;
pub mod red;
pub mod stack;
pub mod status;

pub use launch::Bin;
pub use red::Need;
pub use red::expect_red;
pub use red::red;
pub use red::run_test;
pub use stack::Backend;
pub use stack::Stack;
