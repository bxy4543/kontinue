use crate::{platform, KtdService, ProcessOutput};
use kt_protocol::{now_unix_nanos, ExecRequest, ExecResponse, ProcessInfo, ProcessLogsResponse};
use std::io::{Read, Write};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MAX_PROCESS_OUTPUT_BYTES: usize = 1024 * 1024;

impl KtdService {
    pub fn list_processes(&self) -> Vec<ProcessInfo> {
        self.state
            .lock()
            .map(|g| g.procs.values().cloned().collect())
            .unwrap_or_default()
    }

    fn append_process_output(&self, pid: u32, stdout: bool, bytes: &[u8]) {
        let Ok(mut g) = self.state.lock() else { return };
        let Some(output) = g.process_outputs.get_mut(&pid) else {
            return;
        };
        let target = if stdout {
            &mut output.stdout
        } else {
            &mut output.stderr
        };
        if target.len() >= MAX_PROCESS_OUTPUT_BYTES {
            output.truncated = true;
            return;
        }
        let remaining = MAX_PROCESS_OUTPUT_BYTES - target.len();
        if bytes.len() > remaining {
            target.extend_from_slice(&bytes[..remaining]);
            output.truncated = true;
        } else {
            target.extend_from_slice(bytes);
        }
    }

    pub fn process_logs(&self, pid: u32) -> Result<ProcessLogsResponse, (u16, String)> {
        let g = self
            .state
            .lock()
            .map_err(|_| (500, "poisoned lock".to_string()))?;
        let info = g
            .procs
            .get(&pid)
            .ok_or_else(|| (404, format!("process {} not found", pid)))?;
        let output = g.process_outputs.get(&pid);
        Ok(ProcessLogsResponse {
            pid,
            stdout: output
                .map(|v| String::from_utf8_lossy(&v.stdout).into_owned())
                .unwrap_or_default(),
            stderr: output
                .map(|v| String::from_utf8_lossy(&v.stderr).into_owned())
                .unwrap_or_default(),
            output_truncated: output.map(|v| v.truncated).unwrap_or(false),
            running: info.running,
            exit_code: info.exit_code,
            timed_out: info.timed_out,
        })
    }

    pub fn kill_process(&self, pid: u32) -> Result<(), (u16, String)> {
        let child = {
            let g = self
                .state
                .lock()
                .map_err(|_| (500, "poisoned lock".to_string()))?;
            g.process_children
                .get(&pid)
                .cloned()
                .ok_or_else(|| (404, format!("process {} not found", pid)))?
        };
        let mut child = child
            .lock()
            .map_err(|_| (500, "poisoned process lock".to_string()))?;
        // The waiter may already have reaped this PID and be draining its pipes.
        if child
            .try_wait()
            .map_err(|e| (500, e.to_string()))?
            .is_none()
        {
            terminate_child_group(&mut child);
        }
        Ok(())
    }

    pub fn exec(self: &Arc<Self>, req: ExecRequest) -> Result<ExecResponse, (u16, String)> {
        if req.command.is_empty() {
            return Err((400, "command cannot be empty".to_string()));
        }

        let base_env = {
            let mut g = self
                .state
                .lock()
                .map_err(|_| (500, "poisoned lock".to_string()))?;
            if g.frozen {
                return Err((
                    503,
                    "sandbox workload cgroup is frozen for checkpointing".to_string(),
                ));
            }
            g.in_flight_spawns += 1;
            let mut m = g.env_vars.clone();
            if !g.sandbox_id.is_empty() {
                m.insert("SANDBOX_ID".to_string(), g.sandbox_id.clone());
            }
            m
        };

        let mut cmd = Command::new(&req.command[0]);
        if req.command.len() > 1 {
            cmd.args(&req.command[1..]);
        }
        if !req.working_dir.is_empty() {
            cmd.current_dir(&req.working_dir);
        }
        for (k, v) in &base_env {
            cmd.env(k, v);
        }
        for (k, v) in &req.env {
            cmd.env(k, v);
        }
        cmd.env_remove("KTD_BOOTSTRAP_TOKEN");
        cmd.env_remove("KTD_INITIAL_ACCESS_TOKEN");
        if !req.stdin.is_empty() {
            cmd.stdin(Stdio::piped());
        } else {
            cmd.stdin(Stdio::null());
        }
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        // Tenant processes must not inherit CAP_SYS_PTRACE or a user namespace.
        // The drop and seccomp filter run after fork, in the child.
        let mut spawn_guard = match platform::begin_spawn_guard() {
            Ok(guard) => guard,
            Err(e) => {
                if let Ok(mut g) = self.state.lock() {
                    g.in_flight_spawns = g.in_flight_spawns.saturating_sub(1);
                    if g.in_flight_spawns == 0 {
                        self.spawn_cv.notify_all();
                    }
                }
                return Err((500, e));
            }
        };
        let child_fd = spawn_guard.child_fd();
        #[cfg(unix)]
        // SAFETY: The spawn guard keeps the inherited socket open until spawn returns.
        unsafe {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
            cmd.pre_exec(move || {
                platform::finish_spawn_in_child(child_fd).map_err(std::io::Error::other)
            });
        }

        let start = Instant::now();
        let started_unix_ms = (now_unix_nanos() / 1_000_000).max(0);
        let spawn_res = cmd.spawn();
        if spawn_res.is_ok() {
            let parent_fd = spawn_guard.take_parent_fd();
            if parent_fd >= 0 {
                std::thread::spawn(move || platform::supervise_spawn_guard(parent_fd));
            }
        }

        // Protect the child from PID 1's orphan reaper until its waiter owns it.
        if let Ok(mut g) = self.state.lock() {
            if spawn_res.is_ok() {
                g.active_fg_waits += 1;
            }
            g.in_flight_spawns = g.in_flight_spawns.saturating_sub(1);
            if g.in_flight_spawns == 0 {
                self.spawn_cv.notify_all();
            }
        }

        let child = spawn_res.map_err(|e| (500, format!("spawn {:?}: {}", req.command[0], e)))?;
        self.supervise_child(req, child, start, started_unix_ms)
    }

    pub(super) fn supervise_child(
        self: &Arc<Self>,
        req: ExecRequest,
        mut child: Child,
        start: Instant,
        started_unix_ms: i64,
    ) -> Result<ExecResponse, (u16, String)> {
        let pid = child.id();

        let stdin_writer = if !req.stdin.is_empty() {
            child.stdin.take().map(|mut sin| {
                let input = req.stdin.into_bytes();
                thread::spawn(move || {
                    let _ = sin.write_all(&input);
                })
            })
        } else {
            None
        };

        {
            if let Ok(mut g) = self.state.lock() {
                g.procs.insert(
                    pid,
                    ProcessInfo {
                        pid,
                        command: req.command.clone(),
                        started_at_unix_ms: started_unix_ms,
                        running: true,
                        exit_code: 0,
                        timed_out: false,
                    },
                );
                g.process_outputs.insert(
                    pid,
                    ProcessOutput {
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        truncated: false,
                    },
                );
            }
        }

        if req.background {
            let stdout_reader = child.stdout.take().map(|mut out_pipe| {
                let svc = Arc::clone(self);
                thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match out_pipe.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => svc.append_process_output(pid, true, &buf[..n]),
                        }
                    }
                })
            });
            let stderr_reader = child.stderr.take().map(|mut err_pipe| {
                let svc = Arc::clone(self);
                thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match err_pipe.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => svc.append_process_output(pid, false, &buf[..n]),
                        }
                    }
                })
            });
            let child = Arc::new(Mutex::new(child));
            if let Ok(mut g) = self.state.lock() {
                g.process_children.insert(pid, Arc::clone(&child));
            }
            self.leave_foreground_wait();
            let svc = Arc::clone(self);
            std::thread::spawn(move || {
                let (code, timed_out) =
                    poll_child(&child, start, req.timeout_ms).unwrap_or_else(|e| {
                        eprintln!("wait for process {pid}: {e}");
                        (-1, false)
                    });
                if let Some(reader) = stdout_reader {
                    let _ = reader.join();
                }
                if let Some(reader) = stderr_reader {
                    let _ = reader.join();
                }
                if let Ok(mut g) = svc.state.lock() {
                    if let Some(info) = g.procs.get_mut(&pid) {
                        info.running = false;
                        info.exit_code = code;
                        info.timed_out = timed_out;
                    }
                    g.process_children.remove(&pid);
                }
            });
            return Ok(ExecResponse {
                pid,
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
                duration_ms: start.elapsed().as_millis() as i64,
                timed_out: false,
            });
        }

        let stdout_reader = child.stdout.take().map(|mut out_pipe| {
            thread::spawn(move || {
                let mut bytes = Vec::new();
                let _ = out_pipe.read_to_end(&mut bytes);
                bytes
            })
        });
        let stderr_reader = child.stderr.take().map(|mut err_pipe| {
            thread::spawn(move || {
                let mut bytes = Vec::new();
                let _ = err_pipe.read_to_end(&mut bytes);
                bytes
            })
        });

        let wait_res = if req.timeout_ms > 0 {
            poll_child(&Mutex::new(child), start, req.timeout_ms)
        } else {
            child.wait().map(|status| (exit_code(status), false))
        };
        if let Some(writer) = stdin_writer {
            let _ = writer.join();
        }
        let stdout_bytes = stdout_reader
            .and_then(|reader| reader.join().ok())
            .unwrap_or_default();
        let stderr_bytes = stderr_reader
            .and_then(|reader| reader.join().ok())
            .unwrap_or_default();
        self.leave_foreground_wait();
        let (exit_code, timed_out) = wait_res.as_ref().copied().unwrap_or((-1, false));
        if let Ok(mut g) = self.state.lock() {
            if let Some(info) = g.procs.get_mut(&pid) {
                info.running = false;
                info.exit_code = exit_code;
                info.timed_out = timed_out;
            }
        }

        wait_res.map_err(|e| (500, format!("wait child {pid}: {e}")))?;
        Ok(ExecResponse {
            pid,
            exit_code,
            stdout: String::from_utf8_lossy(&stdout_bytes).into_owned(),
            stderr: String::from_utf8_lossy(&stderr_bytes).into_owned(),
            duration_ms: start.elapsed().as_millis() as i64,
            timed_out,
        })
    }
}

fn exit_code(status: ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    status.code().unwrap_or(-1)
}

// Both the waiter and kill_process may inspect the child. Never sleep or
// perform a blocking wait while holding the handle needed for cancellation.
fn poll_child(
    child: &Mutex<Child>,
    start: Instant,
    timeout_ms: i64,
) -> std::io::Result<(i32, bool)> {
    let timeout = (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms as u64));
    let mut timed_out = false;
    let mut interval = Duration::from_millis(5);
    loop {
        {
            let mut child = child
                .lock()
                .map_err(|_| std::io::Error::other("poisoned process lock"))?;
            if let Some(status) = child.try_wait()? {
                return Ok(if timed_out {
                    (124, true)
                } else {
                    (exit_code(status), false)
                });
            }
            if !timed_out && timeout.is_some_and(|limit| start.elapsed() >= limit) {
                terminate_child_group(&mut child);
                timed_out = true;
            }
        }
        let delay = match timeout {
            Some(limit) if !timed_out => interval.min(limit.saturating_sub(start.elapsed())),
            _ => interval,
        };
        thread::sleep(delay);
        interval = (interval * 2).min(Duration::from_millis(100));
    }
}

fn terminate_child_group(child: &mut Child) {
    #[cfg(unix)]
    {
        // Hydrator commands run in their own process group. Kill descendants
        // too so inherited stdout/stderr pipes cannot keep the request open.
        // SAFETY: The child owns the process group created before exec and has not been reaped.
        unsafe {
            let _ = libc::kill(-(child.id() as i32), libc::SIGKILL);
        }
    }
    let _ = child.kill();
}
