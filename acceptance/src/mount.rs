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

//! FUSE prerequisites, the kernel's mount table, and unmounting. Mounts
//! exist on Linux only; elsewhere the mount table is empty and FUSE is
//! reported missing, so mount tests skip.

use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use crate::process::QuickError;
use crate::process::quick_command;

/// How long `fusermount3` may take, for a probe or an unmount.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether this machine can run mount tests: Linux, `/dev/fuse` opens for
/// reading and writing, and `fusermount3` runs. The error says what is
/// missing. A probe that hangs is not a missing prerequisite: it panics, and
/// the test fails.
pub fn fuse_available() -> Result<(), String> {
    if !cfg!(target_os = "linux") {
        return Err(format!(
            "FUSE: mount tests need Linux (this is {})",
            std::env::consts::OS
        ));
    }
    let mut missing = Vec::new();
    if let Err(err) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")
    {
        missing.push(format!("/dev/fuse cannot be opened ({err})"));
    }
    let mut probe = std::process::Command::new("fusermount3");
    probe.arg("--version");
    match quick_command(probe, PROBE_TIMEOUT) {
        Ok(output) if output.status.success() => {}
        Ok(output) => missing.push(format!("fusermount3 --version failed: {}", output.status)),
        Err(QuickError::Failed(err)) => missing.push(format!("fusermount3 --version: {err}")),
        Err(err @ QuickError::TimedOut(_)) => panic!("probe `fusermount3 --version`: {err}"),
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!("FUSE: {}", missing.join("; ")))
    }
}

/// Every mount point at or below `root`, from `/proc/self/mountinfo`. A dead
/// FUSE mount (its daemon killed) is listed too: this reads the kernel's
/// table and stats nothing. Off Linux there are no mounts. An unreadable or
/// malformed table is an error, never "no mounts".
pub fn mounts_under(root: &Path) -> Result<Vec<PathBuf>, String> {
    if !cfg!(target_os = "linux") {
        return Ok(vec![]);
    }
    let table = std::fs::read_to_string("/proc/self/mountinfo")
        .map_err(|err| format!("cannot read /proc/self/mountinfo: {err}"))?;
    let mut mounts = Vec::new();
    for line in table.lines() {
        // Field 5 is the mount point.
        let field = line
            .split(' ')
            .nth(4)
            .ok_or_else(|| format!("malformed /proc/self/mountinfo line: {line:?}"))?;
        let mount_point = PathBuf::from(unescape_mountinfo(field));
        if mount_point.starts_with(root) {
            mounts.push(mount_point);
        }
    }
    Ok(mounts)
}

/// Whether `path` itself is a mount point.
pub fn is_mounted(path: &Path) -> Result<bool, String> {
    Ok(mounts_under(path)?.iter().any(|mount| mount == path))
}

/// mountinfo escapes space, tab, newline and backslash as `\ooo`.
fn unescape_mountinfo(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let octal = bytes
            .get(i + 1..i + 4)
            .filter(|digits| digits.iter().all(|digit| (b'0'..=b'7').contains(digit)));
        if bytes[i] == b'\\'
            && let Some(digits) = octal
        {
            let code = digits
                .iter()
                .fold(0u8, |code, digit| code.wrapping_mul(8) + (digit - b'0'));
            out.push(code);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Unmounts `mount`: `fusermount3 -u`, then the lazy `fusermount3 -uz` if it
/// is still mounted. Returns what happened, for messages.
pub fn unmount(mount: &Path) -> String {
    unmount_with(mount, &["-u", "-uz"])
}

/// Lazily unmounts `mount` (`fusermount3 -uz`), for mounts whose daemon is
/// gone.
pub fn unmount_lazy(mount: &Path) -> String {
    unmount_with(mount, &["-uz"])
}

fn unmount_with(mount: &Path, attempts: &[&str]) -> String {
    let mut report = Vec::new();
    for flags in attempts {
        match is_mounted(mount) {
            Ok(false) => break,
            Ok(true) => {}
            Err(err) => report.push(err),
        }
        let mut command = std::process::Command::new("fusermount3");
        command.arg(flags).arg(mount);
        match quick_command(command, PROBE_TIMEOUT) {
            Ok(output) => report.push(format!(
                "fusermount3 {flags}: {} {}",
                output.status,
                output.stderr.trim()
            )),
            Err(err) => report.push(format!("fusermount3 {flags}: {err}")),
        }
    }
    report.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unescape_mountinfo() {
        assert_eq!(unescape_mountinfo("/tmp/a\\040b"), "/tmp/a b");
        assert_eq!(unescape_mountinfo("/tmp/plain"), "/tmp/plain");
        assert_eq!(
            unescape_mountinfo("/tmp/back\\134slash"),
            "/tmp/back\\slash"
        );
    }
}
