#![doc = include_str!("../README.md")]
#![deny(missing_docs)]
#![deny(warnings)]
#![deny(rust_2018_idioms)]
#![deny(clippy::pedantic)]
#![deny(clippy::nursery)]

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use arg_picker::Picker;
use arg_picker::consts::UNMATCHED;
use arg_picker::macros::arg;
use async_stream::stream;
use axum::body::Bytes;
use axum::extract::{Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

const DEFAULT_MCP_PORT: u16 = 8765;
const DEFAULT_TIMEOUT_SECS: u64 = 120;
const MAX_TIMEOUT_SECS: u64 = 3600;
const CONNECT_TIMEOUT_SECS: u64 = 120;
const SCP_DEFAULT_TIMEOUT_SECS: u64 = 600;
const UPLOAD_CHUNK_BYTES: usize = 16 * 1024;
const DOWNLOAD_CHUNK_BYTES: usize = 64 * 1024;
const MAX_READ_BYTES: usize = 8 * 1024 * 1024;
const MAX_RETURN_BYTES: usize = 256 * 1024;
const LATEST_PROTOCOL: &str = "2025-06-18";
const SUPPORTED_PROTOCOLS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];
const USAGE: &str = "usage: ssh-mcp <user@host> [--port <port>] [--ssh-port <port>]";

#[derive(Clone)]
struct Args {
    target: String,
    port: u16,
    ssh_port: Option<u16>,
}

struct AppState {
    ssh: SessionManager,
    sse_sessions: Mutex<HashMap<String, mpsc::Sender<String>>>,
    origin: String,
}

struct SessionManager {
    config: Args,
    session: Mutex<Option<SshSession>>,
    remote_info: Mutex<String>,
}

struct SshSession {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_buffer: Arc<Mutex<VecDeque<String>>>,
    stderr_task: JoinHandle<()>,
    remote_info: String,
    bash_available: bool,
}

struct ExecOutput {
    code: i32,
    output: Vec<u8>,
}

#[derive(Debug)]
struct ExecFailure {
    message: String,
    partial: Vec<u8>,
}

struct RunError {
    message: String,
    partial: Vec<u8>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("ssh-mcp: {error:#}");
        std::process::exit(1);
    }
}

fn parse_args() -> Result<Args> {
    let (target, port, ssh_port, unmatched) = Picker::from_args_skip(1)
        .pick(arg![Option<String>])
        .or_default()
        .pick(arg![port: Option<String>])
        .or_default()
        .pick(arg![ssh_port: Option<String>, "ssh-port"])
        .or_default()
        .pick(&UNMATCHED)
        .unwrap();

    if !unmatched.is_empty() {
        let extras = unmatched
            .iter()
            .map(|entry| entry.raw.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        return Err(anyhow!("unexpected arguments: {extras}\n{USAGE}"));
    }

    let Some(target) = target.filter(|value| !value.trim().is_empty()) else {
        return Err(anyhow!("missing DESTINATION\n{USAGE}"));
    };

    let port = match port {
        Some(value) => value
            .parse::<u16>()
            .map_err(|_| anyhow!("invalid --port value: {value}\n{USAGE}"))?,
        None => DEFAULT_MCP_PORT,
    };

    let ssh_port = ssh_port
        .map(|value| {
            value
                .parse::<u16>()
                .map_err(|_| anyhow!("invalid --ssh-port value: {value}\n{USAGE}"))
        })
        .transpose()?;

    Ok(Args {
        target,
        port,
        ssh_port,
    })
}

async fn run() -> Result<()> {
    let args = parse_args()?;
    let ssh = SessionManager::new(args.clone());

    println!("ssh-mcp {}", env!("CARGO_PKG_VERSION"));
    ssh.start().await?;

    let remote = ssh.remote_info.lock().await.clone();
    if remote.is_empty() {
        println!("ssh-mcp: SSH session ready for {}", args.target);
    } else {
        println!("ssh-mcp: SSH session ready for {} ({remote})", args.target);
    }

    let listener = TcpListener::bind(("127.0.0.1", args.port))
        .await
        .with_context(|| format!("failed to bind 127.0.0.1:{}", args.port))?;
    let port = listener.local_addr()?.port();
    let origin = format!("127.0.0.1:{port}");
    let state = Arc::new(AppState {
        ssh,
        sse_sessions: Mutex::new(HashMap::new()),
        origin,
    });

    println!("ssh-mcp: MCP streamable HTTP endpoint: http://127.0.0.1:{port}/mcp");
    println!("ssh-mcp: MCP legacy SSE endpoint:      http://127.0.0.1:{port}/sse");
    println!("ssh-mcp: loopback only; press Ctrl+C to stop");

    axum::serve(listener, build_router(state.clone()))
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    state.ssh.disconnect().await;
    println!("ssh-mcp: stopped");
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

impl SessionManager {
    fn new(config: Args) -> Self {
        Self {
            config,
            session: Mutex::new(None),
            remote_info: Mutex::new(String::new()),
        }
    }

    async fn start(&self) -> Result<()> {
        let mut slot = self.session.lock().await;
        self.ensure_session(&mut slot).await
    }

    async fn bash(
        &self,
        command: &str,
        timeout_secs: u64,
    ) -> std::result::Result<ExecOutput, RunError> {
        self.execute(command, timeout_secs, true).await
    }

    async fn script(
        &self,
        script: &str,
        timeout_secs: u64,
    ) -> std::result::Result<ExecOutput, RunError> {
        self.execute(script, timeout_secs, false).await
    }

    async fn execute(
        &self,
        input: &str,
        timeout_secs: u64,
        as_bash: bool,
    ) -> std::result::Result<ExecOutput, RunError> {
        let mut slot = self.session.lock().await;
        if let Err(error) = self.ensure_session(&mut slot).await {
            return Err(RunError {
                message: format!("{error:#}"),
                partial: Vec::new(),
            });
        }
        let duration = Duration::from_secs(timeout_secs);
        let result = {
            let Some(session) = slot.as_mut() else {
                return Err(RunError {
                    message: "SSH session unavailable".to_string(),
                    partial: Vec::new(),
                });
            };
            if as_bash {
                session.exec_bash(input, duration).await
            } else {
                session.exec_script(input, duration).await
            }
        };
        match result {
            Ok(output) => {
                drop(slot);
                Ok(output)
            }
            Err(failure) => {
                if let Some(mut session) = slot.take() {
                    session.shutdown().await;
                }
                drop(slot);
                Err(RunError {
                    message: failure.message,
                    partial: failure.partial,
                })
            }
        }
    }

    async fn disconnect(&self) {
        let mut slot = self.session.lock().await;
        if let Some(mut session) = slot.take() {
            session.shutdown().await;
        }
    }

    async fn ensure_session(&self, slot: &mut Option<SshSession>) -> Result<()> {
        if let Some(session) = slot.as_mut()
            && !session.is_finished()
        {
            return Ok(());
        }
        if let Some(mut stale) = slot.take() {
            stale.shutdown().await;
        }
        println!("ssh-mcp: opening SSH session to {}", self.config.target);
        let session = Box::pin(SshSession::connect(&self.config)).await?;
        *self.remote_info.lock().await = session.remote_info.clone();
        *slot = Some(session);
        Ok(())
    }
}

impl SshSession {
    async fn connect(config: &Args) -> Result<Self> {
        let mut command = Command::new("ssh");
        command.arg("-T");
        command.args(["-o", "ConnectTimeout=15"]);
        command.args(["-o", "ServerAliveInterval=30"]);
        command.args(["-o", "ServerAliveCountMax=3"]);
        command.args(["-o", "StrictHostKeyChecking=accept-new"]);
        if let Some(port) = config.ssh_port {
            command.arg("-p").arg(port.to_string());
        }
        command.arg("--").arg(&config.target).arg("sh");
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = command
            .spawn()
            .context("failed to start the ssh client; make sure ssh is installed and on PATH")?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("failed to capture ssh stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("failed to capture ssh stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("failed to capture ssh stderr"))?;
        let stderr_buffer = Arc::new(Mutex::new(VecDeque::new()));
        let stderr_task = tokio::spawn(drain_stderr(BufReader::new(stderr), stderr_buffer.clone()));

        let mut session = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr_buffer,
            stderr_task,
            remote_info: String::new(),
            bash_available: false,
        };

        let probe = "printf 'BASH='; if command -v bash >/dev/null 2>&1; then printf 'yes'; else printf 'no'; fi; printf '\\n'; uname -srm 2>/dev/null || printf 'unknown'";
        match session
            .exec_script(probe, Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .await
        {
            Ok(output) => {
                let text = String::from_utf8_lossy(&output.output);
                let mut lines = text.lines();
                let first = lines.next().unwrap_or_default();
                session.bash_available = first.trim().eq_ignore_ascii_case("BASH=yes");
                let remote = lines
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .collect::<Vec<_>>()
                    .join(" ");
                session.remote_info = if remote.is_empty() {
                    "unknown".to_string()
                } else {
                    remote
                };
                Ok(session)
            }
            Err(failure) => {
                tokio::time::sleep(Duration::from_millis(300)).await;
                let details = session.stderr_tail().await;
                session.shutdown().await;
                let details = if details.is_empty() {
                    String::new()
                } else {
                    format!("\nssh output:\n{details}")
                };
                Err(anyhow!(
                    "SSH connection to {} failed: {}{}\nPassword and passphrase prompts require an interactive terminal; prefer SSH keys or ssh-agent for unattended starts. The remote account also needs a POSIX sh.",
                    config.target,
                    failure.message,
                    details
                ))
            }
        }
    }

    async fn exec_script(
        &mut self,
        script: &str,
        timeout: Duration,
    ) -> std::result::Result<ExecOutput, ExecFailure> {
        let token = format!("__SSH_MCP_{:032x}__", rand::random::<u128>());
        let payload = format!("( {script}\n) 2>&1\nprintf '{token}%s\\n' \"$?\"\n");
        if let Err(error) = self.stdin.write_all(payload.as_bytes()).await {
            return Err(ExecFailure {
                message: format!("failed to send the command to the SSH session: {error}"),
                partial: Vec::new(),
            });
        }
        if let Err(error) = self.stdin.flush().await {
            return Err(ExecFailure {
                message: format!("failed to flush the SSH session: {error}"),
                partial: Vec::new(),
            });
        }
        Box::pin(read_result(
            &mut self.stdout,
            token.as_bytes(),
            Instant::now() + timeout,
            timeout,
        ))
        .await
    }

    async fn exec_bash(
        &mut self,
        command: &str,
        timeout: Duration,
    ) -> std::result::Result<ExecOutput, ExecFailure> {
        let command = command.replace("\r\n", "\n");
        let runner = if self.bash_available {
            "bash --noprofile --norc"
        } else {
            "sh"
        };
        let script = format!("{runner} -c {} </dev/null", shell_quote(&command));
        self.exec_script(&script, timeout).await
    }

    fn is_finished(&mut self) -> bool {
        !matches!(self.child.try_wait(), Ok(None))
    }

    async fn stderr_tail(&self) -> String {
        let lines = self.stderr_buffer.lock().await;
        let start = lines.len().saturating_sub(20);
        lines
            .iter()
            .skip(start)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    }

    async fn shutdown(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
        self.stderr_task.abort();
    }
}

impl Drop for SshSession {
    fn drop(&mut self) {
        self.stderr_task.abort();
    }
}

async fn drain_stderr(mut reader: BufReader<ChildStderr>, buffer: Arc<Mutex<VecDeque<String>>>) {
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let text = String::from_utf8_lossy(&line).trim_end().to_string();
                if text.is_empty() {
                    continue;
                }
                let mut lines = buffer.lock().await;
                if lines.len() >= 200 {
                    lines.pop_front();
                }
                lines.push_back(text);
            }
        }
    }
}

async fn read_result<R: AsyncRead + Unpin>(
    reader: &mut R,
    token: &[u8],
    deadline: Instant,
    timeout: Duration,
) -> std::result::Result<ExecOutput, ExecFailure> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 16384];
    let mut search_from = 0usize;
    let mut token_pos: Option<usize> = None;

    loop {
        if token_pos.is_none() {
            if let Some(offset) = find_bytes(&buffer, token, search_from) {
                token_pos = Some(offset);
            } else {
                search_from = buffer.len().saturating_sub(token.len());
            }
        }

        if let Some(position) = token_pos {
            let code_start = position + token.len();
            if let Some(newline) = buffer[code_start..].iter().position(|byte| *byte == b'\n') {
                let code_text = String::from_utf8_lossy(&buffer[code_start..code_start + newline]);
                let code = code_text.trim().parse::<i32>().map_err(|_| ExecFailure {
                    message: format!("unexpected exit marker payload: {code_text:?}"),
                    partial: buffer[..position].to_vec(),
                })?;
                return Ok(ExecOutput {
                    code,
                    output: buffer[..position].to_vec(),
                });
            }
        }

        if buffer.len() > MAX_READ_BYTES {
            return Err(ExecFailure {
                message: format!(
                    "remote output exceeded {} MiB before completion",
                    MAX_READ_BYTES / (1024 * 1024)
                ),
                partial: buffer,
            });
        }

        let Ok(read) = timeout_at(deadline, reader.read(&mut chunk)).await else {
            return Err(ExecFailure {
                message: format!("command timed out after {}s", timeout.as_secs()),
                partial: buffer,
            });
        };

        match read {
            Ok(0) => {
                return Err(ExecFailure {
                    message: "the SSH session closed before the command completed".to_string(),
                    partial: buffer,
                });
            }
            Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            Err(error) => {
                return Err(ExecFailure {
                    message: format!("failed to read from the SSH session: {error}"),
                    partial: buffer,
                });
            }
        }
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if needle.is_empty() || from >= haystack.len() {
        return None;
    }
    haystack[from..]
        .windows(needle.len())
        .position(|window| window == needle)
        .map(|position| position + from)
}

fn shell_quote(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('\'');
    for ch in value.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

fn octal_escape(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 4);
    for &byte in bytes {
        out.push('\\');
        out.push('0');
        out.push(char::from(OCTAL_DIGITS[usize::from(byte >> 6)]));
        out.push(char::from(OCTAL_DIGITS[usize::from((byte >> 3) & 0o7)]));
        out.push(char::from(OCTAL_DIGITS[usize::from(byte & 0o7)]));
    }
    out
}

fn remaining_secs(deadline: Instant) -> std::result::Result<u64, String> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err("scp timed out".to_string());
    }
    Ok(remaining.as_secs().max(1))
}

fn run_error_text(error: RunError) -> String {
    if error.partial.is_empty() {
        error.message
    } else {
        format!(
            "{}\npartial_output:\n{}",
            error.message,
            render(&error.partial)
        )
    }
}

fn require_success(output: &ExecOutput, action: &str) -> std::result::Result<(), String> {
    if output.code == 0 {
        return Ok(());
    }
    let detail = render(&output.output);
    let detail = detail.trim();
    if detail.is_empty() {
        Err(format!("{action} failed with exit code {}", output.code))
    } else {
        Err(format!(
            "{action} failed with exit code {}: {detail}",
            output.code
        ))
    }
}

const OCTAL_DIGITS: [u8; 8] = *b"01234567";

async fn call_tool(state: &AppState, params: &Value) -> std::result::Result<Value, (i64, String)> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_params("missing tool name"))?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));

    match name {
        "bash" => {
            let command = arguments
                .get("command")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_params("bash requires a string 'command'"))?;
            if command.trim().is_empty() {
                return Err(invalid_params("command must not be empty"));
            }
            let timeout_secs = parse_timeout(&arguments, DEFAULT_TIMEOUT_SECS)?;
            match state.ssh.bash(command, timeout_secs).await {
                Ok(output) => {
                    let code = output.code;
                    let body = if output.output.is_empty() {
                        "(empty)".to_string()
                    } else {
                        render(&output.output)
                    };
                    Ok(tool_result(
                        false,
                        &format!("exit_code: {code}\noutput:\n{body}"),
                    ))
                }
                Err(failure) => {
                    let mut text = format!("error: {}\n", failure.message);
                    if !failure.partial.is_empty() {
                        text.push_str("partial_output:\n");
                        text.push_str(&render(&failure.partial));
                        text.push('\n');
                    }
                    text.push_str("note: the next call will retry the SSH connection");
                    Ok(tool_result(true, &text))
                }
            }
        }
        "scp" => Box::pin(call_scp(state, &arguments)).await,
        _ => Err((-32602, format!("unknown tool: {name}"))),
    }
}

fn invalid_params(message: &str) -> (i64, String) {
    (-32602, message.to_string())
}

fn parse_timeout(arguments: &Value, default: u64) -> std::result::Result<u64, (i64, String)> {
    match arguments.get("timeout_secs") {
        None | Some(Value::Null) => Ok(default),
        Some(value) => {
            let seconds = value
                .as_u64()
                .ok_or_else(|| invalid_params("timeout_secs must be a positive integer"))?;
            Ok(seconds.clamp(1, MAX_TIMEOUT_SECS))
        }
    }
}

async fn call_scp(
    state: &AppState,
    arguments: &Value,
) -> std::result::Result<Value, (i64, String)> {
    let direction = arguments
        .get("direction")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_params("scp requires 'direction' (upload or download)"))?;
    let local = arguments
        .get("local_path")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_params("scp requires a string 'local_path'"))?;
    let remote = arguments
        .get("remote_path")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_params("scp requires a string 'remote_path'"))?;
    if local.is_empty() || remote.is_empty() {
        return Err(invalid_params("paths must not be empty"));
    }

    let timeout_secs = parse_timeout(arguments, SCP_DEFAULT_TIMEOUT_SECS)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    let started = Instant::now();
    let local_path = Path::new(local);

    let outcome = match direction {
        "upload" => Box::pin(upload_file(state, local_path, remote, deadline)).await,
        "download" => Box::pin(download_file(state, local_path, remote, deadline)).await,
        other => {
            return Err((
                -32602,
                format!("direction must be 'upload' or 'download', got: {other}"),
            ));
        }
    };

    match outcome {
        Ok(bytes) => {
            let elapsed = started.elapsed().as_secs_f64();
            Ok(tool_result(
                false,
                &format!(
                    "direction: {direction}\nlocal_path: {local}\nremote_path: {remote}\nbytes: {bytes}\nelapsed_secs: {elapsed:.2}"
                ),
            ))
        }
        Err(message) => Ok(tool_result(true, &format!("error: {message}"))),
    }
}

async fn upload_file(
    state: &AppState,
    local_path: &Path,
    remote_path: &str,
    deadline: Instant,
) -> std::result::Result<u64, String> {
    if remote_path.ends_with('/') {
        return Err(format!("remote_path must be a file path: {remote_path}"));
    }

    let display = local_path.display();
    let metadata = tokio::fs::metadata(local_path)
        .await
        .map_err(|error| format!("cannot read local file {display}: {error}"))?;
    if !metadata.is_file() {
        return Err(format!("local_path is not a regular file: {display}"));
    }

    let check_script = format!(
        "if [ -d {} ]; then printf 'is a directory\\n' >&2; exit 3; fi",
        shell_quote(remote_path)
    );
    let check = state
        .ssh
        .script(&check_script, remaining_secs(deadline)?)
        .await
        .map_err(run_error_text)?;
    require_success(&check, "checking the remote destination")?;

    let temp_remote = format!("{remote_path}.ssh-mcp-{:016x}.tmp", rand::random::<u64>());
    let result = Box::pin(upload_chunks(
        state,
        local_path,
        remote_path,
        &temp_remote,
        deadline,
    ))
    .await;
    if result.is_err() {
        cleanup_remote(state, &temp_remote).await;
    }
    result
}

async fn upload_chunks(
    state: &AppState,
    local_path: &Path,
    remote_path: &str,
    temp_remote: &str,
    deadline: Instant,
) -> std::result::Result<u64, String> {
    let create = state
        .ssh
        .script(
            &format!(": > {}", shell_quote(temp_remote)),
            remaining_secs(deadline)?,
        )
        .await
        .map_err(run_error_text)?;
    require_success(&create, "creating the remote temporary file")?;

    let display = local_path.display();
    let mut file = tokio::fs::File::open(local_path)
        .await
        .map_err(|error| format!("cannot open local file {display}: {error}"))?;
    let mut buffer = vec![0u8; UPLOAD_CHUNK_BYTES];
    let mut sent: u64 = 0;

    loop {
        let count = file
            .read(&mut buffer)
            .await
            .map_err(|error| format!("cannot read local file {display}: {error}"))?;
        if count == 0 {
            break;
        }
        let script = format!(
            "printf '%b' '{}' >> {}",
            octal_escape(&buffer[..count]),
            shell_quote(temp_remote)
        );
        let output = state
            .ssh
            .script(&script, remaining_secs(deadline)?)
            .await
            .map_err(run_error_text)?;
        require_success(&output, "appending upload data")?;
        sent += count as u64;
    }

    let check = state
        .ssh
        .script(
            &format!("wc -c < {}", shell_quote(temp_remote)),
            remaining_secs(deadline)?,
        )
        .await
        .map_err(run_error_text)?;
    require_success(&check, "verifying the upload")?;
    let reported = String::from_utf8_lossy(&check.output);
    let remote_size: u64 = reported
        .trim()
        .parse()
        .map_err(|_| format!("unexpected remote size: {:?}", reported.trim()))?;
    if remote_size != sent {
        return Err(format!(
            "upload size mismatch: sent {sent} bytes, remote file has {remote_size} bytes"
        ));
    }

    let mv = state
        .ssh
        .script(
            &format!(
                "mv -f {} {}",
                shell_quote(temp_remote),
                shell_quote(remote_path)
            ),
            remaining_secs(deadline)?,
        )
        .await
        .map_err(run_error_text)?;
    require_success(&mv, "moving the uploaded file into place")?;

    Ok(sent)
}

async fn download_file(
    state: &AppState,
    local_path: &Path,
    remote_path: &str,
    deadline: Instant,
) -> std::result::Result<u64, String> {
    if remote_path.ends_with('/') {
        return Err(format!("remote_path must be a file path: {remote_path}"));
    }

    let display = local_path.display();
    if let Ok(metadata) = tokio::fs::metadata(local_path).await
        && metadata.is_dir()
    {
        return Err(format!("local_path is a directory: {display}"));
    }

    let info_script = format!(
        "if [ -f {} ]; then wc -c < {}; else printf 'not a regular file\\n' >&2; exit 4; fi",
        shell_quote(remote_path),
        shell_quote(remote_path)
    );
    let info = state
        .ssh
        .script(&info_script, remaining_secs(deadline)?)
        .await
        .map_err(run_error_text)?;
    require_success(&info, "reading remote file metadata")?;
    let reported = String::from_utf8_lossy(&info.output);
    let size: u64 = reported
        .trim()
        .parse()
        .map_err(|_| format!("unexpected remote size: {:?}", reported.trim()))?;

    let temp_local = local_temp_path(local_path);
    let result = Box::pin(download_chunks(
        state,
        &temp_local,
        remote_path,
        size,
        deadline,
    ))
    .await;
    match result {
        Ok(bytes) => match tokio::fs::rename(&temp_local, local_path).await {
            Ok(()) => Ok(bytes),
            Err(error) => {
                let _ = tokio::fs::remove_file(&temp_local).await;
                Err(format!("cannot write local file {display}: {error}"))
            }
        },
        Err(message) => {
            let _ = tokio::fs::remove_file(&temp_local).await;
            Err(message)
        }
    }
}

async fn download_chunks(
    state: &AppState,
    temp_local: &Path,
    remote_path: &str,
    size: u64,
    deadline: Instant,
) -> std::result::Result<u64, String> {
    let display = temp_local.display();
    let mut file = tokio::fs::File::create(temp_local)
        .await
        .map_err(|error| format!("cannot create local file {display}: {error}"))?;
    let mut written: u64 = 0;
    let mut block: u64 = 0;

    while written < size {
        let command = format!(
            "dd if={} bs={} skip={} count=1 2>/dev/null",
            shell_quote(remote_path),
            DOWNLOAD_CHUNK_BYTES,
            block
        );
        let output = state
            .ssh
            .script(&command, remaining_secs(deadline)?)
            .await
            .map_err(run_error_text)?;
        if output.code != 0 {
            return Err(format!(
                "reading the remote file failed with exit code {} at offset {written}: {}",
                output.code,
                render(&output.output).trim()
            ));
        }
        if output.output.is_empty() {
            return Err(format!(
                "remote file ended at offset {written}, expected {size} bytes"
            ));
        }
        let take = output
            .output
            .len()
            .min(usize::try_from(size - written).unwrap_or(usize::MAX));
        file.write_all(&output.output[..take])
            .await
            .map_err(|error| format!("cannot write local file {display}: {error}"))?;
        written += take as u64;
        block += 1;
    }

    file.flush()
        .await
        .map_err(|error| format!("cannot flush local file {display}: {error}"))?;
    Ok(written)
}

async fn cleanup_remote(state: &AppState, path: &str) {
    let _ = state
        .ssh
        .script(&format!("rm -f {}", shell_quote(path)), 10)
        .await;
}

fn local_temp_path(path: &Path) -> PathBuf {
    let name = path.file_name().map_or_else(
        || "download".to_string(),
        |name| name.to_string_lossy().into_owned(),
    );
    let temp_name = format!(".{name}.ssh-mcp-{:016x}.tmp", rand::random::<u64>());
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(temp_name),
        _ => PathBuf::from(temp_name),
    }
}

fn tool_result(is_error: bool, text: &str) -> Value {
    json!({
        "content": [{"type": "text", "text": text}],
        "isError": is_error
    })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "bash",
            "description": "Run a shell command on the SSH host, using bash when available and sh otherwise, and return combined stdout/stderr plus the exit code. Each call starts a fresh shell, so cd and exports do not persist. Detach long-running processes; a timeout resets the SSH session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Command to execute on the remote host."
                    },
                    "timeout_secs": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_TIMEOUT_SECS,
                        "description": "Execution timeout in seconds (default 120, maximum 3600)."
                    }
                },
                "required": ["command"],
                "additionalProperties": false
            }
        },
        {
            "name": "scp",
            "description": "Copy a single file between the machine running ssh-mcp and the SSH host over the existing session. Uploads and downloads are binary safe; the destination is replaced only after the transfer succeeds. Directories are not supported.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "direction": {
                        "type": "string",
                        "enum": ["upload", "download"],
                        "description": "upload moves local_path to remote_path; download moves remote_path to local_path."
                    },
                    "local_path": {
                        "type": "string",
                        "description": "Path on the machine running ssh-mcp."
                    },
                    "remote_path": {
                        "type": "string",
                        "description": "Path on the SSH host."
                    },
                    "timeout_secs": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_TIMEOUT_SECS,
                        "description": "Overall transfer timeout in seconds (default 600, maximum 3600)."
                    }
                },
                "required": ["direction", "local_path", "remote_path"],
                "additionalProperties": false
            }
        }
    ])
}

async fn dispatch(state: &AppState, message: &Value) -> Option<Value> {
    let method = message.get("method").and_then(Value::as_str)?;
    let id = message.get("id").cloned()?;
    let params = message.get("params").cloned().unwrap_or(Value::Null);

    if method.starts_with("notifications/") {
        return None;
    }

    let outcome: std::result::Result<Value, (i64, String)> = match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let version = if SUPPORTED_PROTOCOLS.contains(&requested) {
                requested
            } else {
                LATEST_PROTOCOL
            };
            let target = &state.ssh.config.target;
            Ok(json!({
                "protocolVersion": version,
                "capabilities": {
                    "tools": {"listChanged": false}
                },
                "serverInfo": {
                    "name": "ssh-mcp",
                    "version": env!("CARGO_PKG_VERSION")
                },
                "instructions": format!(
                    "Execute commands and transfer files on {target} through one persistent SSH session. Tools: bash, scp."
                )
            }))
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({"tools": tool_definitions()})),
        "tools/call" => Box::pin(call_tool(state, &params)).await,
        "resources/list" => Ok(json!({"resources": []})),
        "prompts/list" => Ok(json!({"prompts": []})),
        _ => Err((-32601, format!("method not found: {method}"))),
    };

    Some(match outcome {
        Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
        Err((code, message)) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": code, "message": message}
        }),
    })
}

async fn mcp_post(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let message: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            let payload = json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": {"code": -32700, "message": format!("parse error: {error}")}
            });
            return (StatusCode::BAD_REQUEST, Json(payload)).into_response();
        }
    };

    match message {
        Value::Array(messages) => {
            if messages.is_empty() {
                let payload = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": {"code": -32600, "message": "empty batch"}
                });
                return (StatusCode::BAD_REQUEST, Json(payload)).into_response();
            }
            let mut responses = Vec::new();
            for message in &messages {
                if let Some(response) = dispatch(state.as_ref(), message).await {
                    responses.push(response);
                }
            }
            if responses.is_empty() {
                StatusCode::ACCEPTED.into_response()
            } else {
                Json(Value::Array(responses)).into_response()
            }
        }
        message => Box::pin(dispatch(state.as_ref(), &message))
            .await
            .map_or_else(
                || StatusCode::ACCEPTED.into_response(),
                |response| Json(response).into_response(),
            ),
    }
}

#[allow(clippy::unused_async)]
async fn mcp_get() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        "use POST /mcp; the legacy SSE transport is available at GET /sse",
    )
        .into_response()
}

#[allow(clippy::unused_async)]
async fn mcp_delete() -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, "use POST /mcp or GET /sse").into_response()
}

async fn legacy_sse(State(state): State<Arc<AppState>>) -> Response {
    let session_id = format!("{:032x}", rand::random::<u128>());
    let (tx, mut rx) = mpsc::channel::<String>(64);
    state
        .sse_sessions
        .lock()
        .await
        .insert(session_id.clone(), tx);

    let endpoint = format!("http://{}/messages?sessionId={session_id}", state.origin);
    let guard_state = state.clone();
    let guard_id = session_id.clone();
    let stream = stream! {
        let _guard = SseGuard {
            state: guard_state,
            id: guard_id,
        };
        yield Ok::<Event, Infallible>(Event::default().event("endpoint").data(endpoint));
        while let Some(message) = rx.recv().await {
            yield Ok::<Event, Infallible>(Event::default().event("message").data(message));
        }
    };

    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

struct SseGuard {
    state: Arc<AppState>,
    id: String,
}

impl Drop for SseGuard {
    fn drop(&mut self) {
        if let Ok(mut sessions) = self.state.sse_sessions.try_lock() {
            sessions.remove(&self.id);
        }
    }
}

async fn legacy_post(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let Some(session_id) = params.get("sessionId") else {
        return (StatusCode::BAD_REQUEST, "missing sessionId").into_response();
    };
    let sender = state.sse_sessions.lock().await.get(session_id).cloned();
    let Some(sender) = sender else {
        return (StatusCode::NOT_FOUND, "unknown sessionId").into_response();
    };

    let message: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return (StatusCode::BAD_REQUEST, format!("parse error: {error}")).into_response();
        }
    };

    match message {
        Value::Array(messages) => {
            for message in &messages {
                let Some(response) = dispatch(state.as_ref(), message).await else {
                    continue;
                };
                if sender.send(response.to_string()).await.is_err() {
                    break;
                }
            }
        }
        message => {
            if let Some(response) = dispatch(state.as_ref(), &message).await {
                let _ = sender.send(response.to_string()).await;
            }
        }
    }

    StatusCode::ACCEPTED.into_response()
}

#[allow(clippy::unused_async)]
async fn root() -> Response {
    Json(json!({
        "name": "ssh-mcp",
        "endpoints": {
            "streamable_http": "/mcp",
            "sse": "/sse",
            "messages": "/messages"
        }
    }))
    .into_response()
}

async fn loopback_guard(request: Request, next: Next) -> Response {
    let host_ok = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .is_some_and(is_loopback_host);
    let origin_ok = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .is_none_or(is_loopback_origin);

    if !host_ok || !origin_ok {
        return (StatusCode::FORBIDDEN, "loopback access only").into_response();
    }

    next.run(request).await
}

fn is_loopback_host(value: &str) -> bool {
    let value = value.trim();
    if let Some(rest) = value.strip_prefix('[') {
        let host = rest.split(']').next().unwrap_or("");
        return host == "::1";
    }
    let host = value.rsplit_once(':').map_or(value, |(host, _)| host);
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

fn is_loopback_origin(value: &str) -> bool {
    let Some((scheme, rest)) = value.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    let host = rest.split('/').next().unwrap_or("");
    is_loopback_host(host)
}

fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(root))
        .route("/mcp", post(mcp_post).get(mcp_get).delete(mcp_delete))
        .route("/sse", get(legacy_sse))
        .route("/messages", post(legacy_post))
        .layer(middleware::from_fn(loopback_guard))
        .with_state(state)
}

fn render(bytes: &[u8]) -> String {
    let (text, note) = std::str::from_utf8(bytes).map_or_else(
        |_| {
            (
                String::from_utf8_lossy(bytes).into_owned(),
                "[note: output contained non-UTF-8 bytes and was converted lossily]\n",
            )
        },
        |text| (text.to_string(), ""),
    );
    let body = truncate_text(&text, MAX_RETURN_BYTES);
    format!("{note}{body}")
}

fn truncate_text(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let head_limit = max_bytes / 2;
    let tail_limit = max_bytes - head_limit;
    let head_end = floor_boundary(text, head_limit);
    let tail_start = ceil_boundary(text, text.len() - tail_limit);
    if tail_start <= head_end {
        return format!(
            "{}\n[... {} bytes omitted ...]",
            &text[..head_end],
            text.len() - head_end
        );
    }
    let omitted = tail_start - head_end;
    format!(
        "{}\n[... {omitted} bytes omitted ...]\n{}",
        &text[..head_end],
        &text[tail_start..]
    )
}

fn floor_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

#[cfg(test)]
#[allow(clippy::wildcard_imports)]
mod tests {
    use super::*;

    #[test]
    fn quotes_shell_arguments() {
        assert_eq!(shell_quote("echo hi"), "'echo hi'");
        assert_eq!(shell_quote("echo 'hi'"), "'echo '\\''hi'\\'''");
        assert_eq!(shell_quote("a\nb"), "'a\nb'");
    }

    #[test]
    fn escapes_bytes_as_octal() {
        assert_eq!(octal_escape(b"hi"), "\\0150\\0151");
        assert_eq!(octal_escape(&[0, 255]), "\\0000\\0377");
    }

    #[test]
    fn truncates_long_text() {
        let text = "a".repeat(1000);
        let truncated = truncate_text(&text, 100);
        assert!(truncated.contains("bytes omitted"));
        let multibyte = "\u{e9}".repeat(1000);
        let truncated = truncate_text(&multibyte, 101);
        assert!(truncated.contains("bytes omitted"));
    }

    #[tokio::test]
    async fn reads_marker_and_exit_code() {
        let (mut client, server) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            client
                .write_all(b"hello\nworld__SSH_MCP_test__7\n")
                .await
                .unwrap();
        });
        let mut reader = BufReader::new(server);
        let result = Box::pin(read_result(
            &mut reader,
            b"__SSH_MCP_test__",
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(5),
        ))
        .await
        .unwrap();
        assert_eq!(result.code, 7);
        assert_eq!(result.output, b"hello\nworld");
    }

    #[test]
    fn validates_loopback_hosts() {
        assert!(is_loopback_host("127.0.0.1:8765"));
        assert!(is_loopback_host("localhost:8765"));
        assert!(is_loopback_host("[::1]:8765"));
        assert!(!is_loopback_host("192.168.1.10:8765"));
        assert!(is_loopback_origin("http://localhost:3000"));
        assert!(!is_loopback_origin("https://example.com"));
    }
}
