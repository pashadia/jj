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

//! Tests of how recipes send revisions.

use super::*;

fn context() -> Context {
    Context {
        invocation: "invocations/1".to_owned(),
        workspace: v1alpha::WorkspaceRef::default(),
        snapshot_policy: v1alpha::SnapshotPolicy::Auto,
        ignore_immutable: false,
        render: v1alpha::RenderOptions::default(),
    }
}

/// The destination of the first step of `spec`.
fn onto(spec: &v1alpha::TransactionSpec) -> v1alpha::revision_set::Selector {
    let location = match spec.steps[0]
        .action
        .as_ref()
        .unwrap()
        .action
        .as_ref()
        .unwrap()
    {
        A::NewCommit(new) => new.location.as_ref(),
        A::MoveCommits(rebase) => rebase.location.as_ref(),
        _ => None,
    };
    location
        .unwrap()
        .onto
        .as_ref()
        .unwrap()
        .selector
        .clone()
        .unwrap()
}

fn single(text: &str) -> v1alpha::revision_set::Selector {
    v1alpha::revision_set::Selector::Revset(text.to_owned())
}

fn ordered(texts: &[&str]) -> v1alpha::revision_set::Selector {
    v1alpha::revision_set::Selector::Revsets(v1alpha::Revsets {
        revsets: texts.iter().map(|&t| t.to_owned()).collect(),
    })
}

/// One destination goes as a single revset, which every jj-daemon takes
/// and evaluates as `Revsets` with that one expression; only several
/// need `Revsets` (capability `revision_set.revsets`).
#[test]
fn test_one_destination_is_a_single_revset() {
    let context = context();
    let new = |revisions: &[&str]| {
        let revisions: Vec<String> = revisions.iter().map(|&r| r.to_owned()).collect();
        onto(&new_commit(&context, &revisions, &[], false))
    };
    assert_eq!(new(&[]), single("@"));
    assert_eq!(new(&["a|b"]), single("a|b"));
    assert_eq!(new(&["b", "a"]), ordered(&["b", "a"]));

    let rebase = |destinations: &[&str]| {
        let destinations: Vec<String> = destinations.iter().map(|&r| r.to_owned()).collect();
        onto(&rebase(
            &context,
            RebaseTarget::Revisions,
            &[],
            &destinations,
            RebaseFlags::default(),
        ))
    };
    assert_eq!(rebase(&["a"]), single("a"));
    assert_eq!(rebase(&["b", "a"]), ordered(&["b", "a"]));
}
