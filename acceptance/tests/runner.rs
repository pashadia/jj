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

//! The acceptance tests: one binary, one module per flow. Each flow test runs
//! on the `local` and the `server` backend (`<flow>::local`,
//! `<flow>::server`). See `acceptance/README.md`.

mod build_out_of_snapshots;
mod checkout_in_mount;
mod conflict_in_mount;
mod crash_after_write_reply;
mod daemon_unavailable;
mod diverged_mount;
mod editor_saves;
mod fetch_over_unsnapshotted_write;
mod file_identity_in_mount;
mod file_operations_snapshot;
mod head_watcher;
mod jj_commands_in_mount;
mod jj_server_unavailable;
mod large_file_and_directory;
mod rapid_saves;
mod read_through_mount;
mod saved_file_snapshot;
mod second_mount_fetch;
mod self_test;
mod status_in_mount;
mod unsupported_commands_in_mount;
mod workspace_versions;
