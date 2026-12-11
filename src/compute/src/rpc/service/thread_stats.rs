// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::{Read, Seek, SeekFrom, Write};
use std::process::Command;

use risingwave_pb::monitor_service::GetThreadStatsResponse;
use thiserror_ext::AsReport;
use tokio::sync::Semaphore;
use tonic::Status;

// Written after detach so GDB diagnostics and thread names cannot be mistaken for the report.
const LOCK_SECTION: &str = "\n--- RisingWave native lock evidence ---\n";
const MAX_DUMP_BYTES: u64 = 16 * 1024 * 1024;
static CAPTURE_PERMIT: Semaphore = Semaphore::const_new(1);

pub(super) async fn capture(lock_details: bool) -> Result<GetThreadStatsResponse, Status> {
    let permit = CAPTURE_PERMIT
        .try_acquire()
        .map_err(|_| Status::resource_exhausted("a native thread capture is already running"))?;
    // The blocking task owns the permit and waits for the debugger even if the RPC is cancelled.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        capture_with_gdb(lock_details)
    })
    .await
    .map_err(|err| {
        Status::internal(format!(
            "native thread capture task failed: {}",
            err.as_report()
        ))
    })?
}

fn capture_with_gdb(lock_details: bool) -> Result<GetThreadStatsResponse, Status> {
    // GDB stops on the first error in a command file. With separate -ex arguments a
    // successful detach could mask a backtrace error and return a partial dump.
    let mut commands = tempfile::tempfile()?;
    let pid = std::process::id();
    if lock_details {
        writeln!(commands, "file -readnever /proc/{pid}/exe")?;
        writeln!(commands, "python\n{}\nend", include_str!("lock_details.py"))?;
        writeln!(commands, "python load_native_symbols('/proc/{pid}/exe')")?;
    }
    writeln!(commands, "attach {pid}")?;
    commands.write_all(b"thread apply all bt 64\n")?;
    if lock_details {
        commands.write_all(b"python lock_report = collect_lock_details()\n")?;
    }
    commands.write_all(b"detach\n")?;
    if lock_details {
        writeln!(commands, "python gdb.write({LOCK_SECTION:?} + lock_report)")?;
    }
    commands.rewind()?;

    // The target cannot drain a pipe or drive a Tokio timer while GDB has stopped its threads.
    let mut output = tempfile::tempfile()?;
    let mut debugger = Command::new("/usr/bin/timeout");
    debugger
        .args(["--foreground", "--signal=KILL", "10s", "/usr/bin/prlimit"])
        .arg(format!("--fsize={MAX_DUMP_BYTES}:{MAX_DUMP_BYTES}"))
        .args(["--core=0:0", "--", "/usr/bin/gdb"])
        .args(["--nx", "--batch", "--quiet"]);
    if !lock_details {
        debugger.arg("--readnever");
    }
    let status = debugger
        .args(["-iex", "set may-call-functions off"])
        .args(["-iex", "set auto-load off"])
        .args(["-iex", "set debuginfod enabled off"])
        .args(["-iex", "set print frame-arguments none"])
        .args(["-x", "/dev/stdin"])
        .env("LC_ALL", "C")
        .env("DEBUGINFOD_URLS", "")
        .stdin(commands)
        .stdout(output.try_clone()?)
        .stderr(output.try_clone()?)
        .status()
        .map_err(|err| {
            Status::internal(format!(
                "failed to run /usr/bin/timeout: {}",
                err.as_report()
            ))
        })?;

    let output_len = output.metadata()?.len();
    if output_len >= MAX_DUMP_BYTES {
        return Err(Status::resource_exhausted(
            "native thread dump reached the 16 MiB limit",
        ));
    }
    if matches!(status.code(), Some(124 | 137)) {
        return Err(Status::deadline_exceeded(
            "GDB thread capture timed out after 10 seconds",
        ));
    }
    let mut bytes = Vec::new();
    if !status.success() {
        // Bound diagnostics carried in gRPC status metadata.
        output.seek(SeekFrom::Start(output_len.saturating_sub(2048)))?;
        output.read_to_end(&mut bytes)?;
        let diagnostic = String::from_utf8_lossy(&bytes);
        if diagnostic.contains("ptrace_scope")
            || diagnostic.contains("ptrace: Operation not permitted")
            || diagnostic.contains("ptrace: Permission denied")
        {
            return Err(Status::permission_denied(format!(
                "GDB capture denied. Check ptrace permissions: {diagnostic}"
            )));
        }
        return Err(Status::internal(format!(
            "GDB capture failed ({status}): {diagnostic}"
        )));
    }
    output.rewind()?;
    output.read_to_end(&mut bytes)?;
    let dump = String::from_utf8(bytes)
        .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned());
    if dump.len() as u64 > MAX_DUMP_BYTES {
        return Err(Status::resource_exhausted(
            "UTF-8 thread dump exceeds the 16 MiB limit",
        ));
    }
    if !dump.lines().any(|line| line.starts_with("#0 ")) {
        return Err(Status::internal("GDB returned no native thread stacks"));
    }
    let (thread_dump, lock_details) = if lock_details {
        let (bt, details) = dump
            .rsplit_once(LOCK_SECTION)
            .ok_or_else(|| Status::internal("GDB returned no lock report"))?;
        (bt.to_owned(), Some(details.to_owned()))
    } else {
        (dump, None)
    };
    Ok(GetThreadStatsResponse {
        thread_dump,
        lock_details,
    })
}
