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

//! Turns the acceptance tests' JSON-lines report into a Markdown table of
//! outcomes, and one of the timings the tests measured, each with its
//! bound and the share of the bound it used.
//!
//! Usage: `acceptance-report [REPORT]` (default: `$JJ_ACCEPTANCE_REPORT`).
//! Prints the tables to stdout (append them to `$GITHUB_STEP_SUMMARY` in
//! CI).
//! Exits 1 if a test is `fixed` or `failed`, or has no outcome after
//! `started` (killed, for example by nextest's timeout); 2 if the report
//! cannot be read.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::ExitCode;

struct Row {
    outcome: String,
    message: String,
    /// `{name, seconds, bound_seconds}` objects.
    measurements: Vec<serde_json::Value>,
}

fn main() -> ExitCode {
    let path = std::env::args_os()
        .nth(1)
        .or_else(|| std::env::var_os("JJ_ACCEPTANCE_REPORT"));
    let Some(path) = path else {
        eprintln!("usage: acceptance-report REPORT (or set JJ_ACCEPTANCE_REPORT)");
        return ExitCode::from(2);
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            eprintln!("cannot read {}: {err}", path.to_string_lossy());
            return ExitCode::from(2);
        }
    };
    // The last line of each (test, backend) wins: `started`, then the
    // outcome.
    let mut rows: BTreeMap<(String, String), Row> = BTreeMap::new();
    for (number, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = match serde_json::from_str(line) {
            Ok(value) => value,
            Err(err) => {
                eprintln!("line {}: {err}", number + 1);
                return ExitCode::from(2);
            }
        };
        let field = |name: &str| value[name].as_str().unwrap_or_default().to_owned();
        rows.insert(
            (field("test"), field("backend")),
            Row {
                outcome: field("outcome"),
                message: field("message"),
                measurements: value["measurements"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
            },
        );
    }
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    let mut table = String::from("| test | backend | outcome | message |\n|---|---|---|---|\n");
    for ((test, backend), row) in &rows {
        let outcome = match row.outcome.as_str() {
            "started" => "failed (no outcome: killed or timed out)",
            other => other,
        };
        *counts
            .entry(outcome.split(' ').next().unwrap_or_default())
            .or_default() += 1;
        writeln!(
            table,
            "| {test} | {backend} | {outcome} | {} |",
            cell(&row.message)
        )
        .unwrap();
    }
    let summary: Vec<String> = counts
        .iter()
        .map(|(outcome, count)| format!("{count} {outcome}"))
        .collect();
    println!("## Acceptance tests\n\n{}\n\n{table}", summary.join(", "));
    let timings = timings_table(&rows);
    if !timings.is_empty() {
        println!("### Timings\n\n{timings}");
    }
    let bad =
        counts.get("fixed").copied().unwrap_or(0) + counts.get("failed").copied().unwrap_or(0);
    if bad > 0 {
        eprintln!("acceptance-report: {bad} test(s) fixed or failed");
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}

/// The timings the tests measured, one row each, or nothing if none did.
fn timings_table(rows: &BTreeMap<(String, String), Row>) -> String {
    let mut table = String::new();
    for ((test, backend), row) in rows {
        for measurement in &row.measurements {
            let seconds = measurement["seconds"].as_f64().unwrap_or_default();
            let bound = measurement["bound_seconds"].as_f64().unwrap_or_default();
            let share = if bound > 0.0 {
                format!("{:.0}%", 100.0 * seconds / bound)
            } else {
                String::new()
            };
            writeln!(
                table,
                "| {test} | {backend} | {} | {seconds:.3} s | {bound:.3} s | {share} |",
                cell(measurement["name"].as_str().unwrap_or_default())
            )
            .unwrap();
        }
    }
    if table.is_empty() {
        return table;
    }
    let header = "| test | backend | timing | measured | bound | of bound |\n";
    format!("{header}|---|---|---|---|---|---|\n{table}")
}

/// One table cell: one line, no pipes, at most 300 characters.
fn cell(message: &str) -> String {
    let flat = message
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('|', "\\|");
    if flat.chars().count() > 300 {
        format!("{}…", flat.chars().take(300).collect::<String>())
    } else {
        flat
    }
}
