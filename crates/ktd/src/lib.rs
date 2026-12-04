//! Core state machine, process executor, and zero-GC HTTP/1.1 server for `ktd`
//! (supporting explicit `Expect: 100-continue` held requests, W3C `traceparent` spans, and `/debug/traces`).

pub mod files;
pub mod platform;
mod pty;

mod http;
mod lifecycle;
mod process;
#[cfg(test)]
mod tests;
pub use http::serve_http;
use std::collections::{BTreeMap, HashMap};
use std::process::Child;
use std::sync::{Arc, Condvar, Mutex};

use kt_protocol::{constant_time_eq, FlightRecorder, ProcessInfo};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct KtdConfig {
    pub version: String,
    pub sandbox_id: String,
    pub bootstrap_token: String,
    pub initial_access_token: String,
    pub machine_id_path: String,
    pub workload_cgroup_dir: String,
    pub control_port: u16,
}

struct InnerState {
    sandbox_id: String,
    execution_id: i64,
    lifecycle_id: String,
    bootstrap_token: String,
    access_token: String,
    env_vars: BTreeMap<String, String>,
    frozen: bool,
    initialized: bool,
    in_flight_spawns: usize,
    active_fg_waits: usize,
    clock_skew_nano: i64,
    procs: HashMap<u32, ProcessInfo>,
    process_outputs: HashMap<u32, ProcessOutput>,
    process_children: HashMap<u32, Arc<Mutex<Child>>>,
}

struct ProcessOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
}

pub struct KtdService {
    cfg: KtdConfig,
    started_at: Instant,
    state: Mutex<InnerState>,
    #[cfg(target_os = "linux")]
    pty_sessions: Mutex<HashMap<u32, Arc<pty::PtyProcess>>>,
    checkpoint_transition: Mutex<()>,
    spawn_cv: Condvar,
    recorder: FlightRecorder,
}

impl KtdService {
    pub fn new(cfg: KtdConfig) -> Arc<Self> {
        Arc::new(Self {
            started_at: Instant::now(),
            recorder: FlightRecorder::new("ktd", 2048),
            #[cfg(target_os = "linux")]
            pty_sessions: Mutex::new(HashMap::new()),
            state: Mutex::new(InnerState {
                sandbox_id: cfg.sandbox_id.clone(),
                execution_id: 0,
                lifecycle_id: String::new(),
                bootstrap_token: cfg.bootstrap_token.clone(),
                access_token: cfg.initial_access_token.clone(),
                env_vars: BTreeMap::new(),
                frozen: false,
                initialized: false,
                in_flight_spawns: 0,
                active_fg_waits: 0,
                clock_skew_nano: 0,
                procs: HashMap::new(),
                process_outputs: HashMap::new(),
                process_children: HashMap::new(),
            }),
            checkpoint_transition: Mutex::new(()),
            spawn_cv: Condvar::new(),
            cfg,
        })
    }

    pub fn start_pid1_reaper(self: &Arc<Self>) {
        if std::process::id() != 1 {
            return;
        }
        let svc = Arc::clone(self);
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_millis(500));
            if let Ok(g) = svc.state.lock() {
                // Only reap reparented orphan grandchildren when no foreground `exec` is waiting on its child PID,
                // preventing `waitpid(-1)` from stealing exit status (`ECHILD`) from `wait_with_output()`!
                if g.active_fg_waits == 0 && g.in_flight_spawns == 0 {
                    platform::reap_orphans_once();
                }
            }
        });
    }

    pub fn recorder(&self) -> &FlightRecorder {
        &self.recorder
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn pty_session(&self, pid: u32) -> Option<Arc<pty::PtyProcess>> {
        self.pty_sessions.lock().ok()?.get(&pid).cloned()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn insert_pty_session(&self, session: Arc<pty::PtyProcess>) {
        if let Ok(mut sessions) = self.pty_sessions.lock() {
            sessions.insert(session.pid(), session);
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn remove_pty_session(&self, pid: u32) {
        if let Ok(mut sessions) = self.pty_sessions.lock() {
            sessions.remove(&pid);
        }
    }

    pub fn verify_bootstrap(&self, token: &str) -> bool {
        let Ok(g) = self.state.lock() else {
            return false;
        };
        !token.is_empty() && constant_time_eq(&g.bootstrap_token, token)
    }

    pub fn verify_access(&self, token: &str) -> bool {
        let Ok(g) = self.state.lock() else {
            return false;
        };
        !token.is_empty() && constant_time_eq(&g.access_token, token)
    }

    pub fn tenant_spawn_env(&self) -> Result<BTreeMap<String, String>, String> {
        let g = self.state.lock().map_err(|_| "poisoned lock".to_string())?;
        if g.frozen {
            return Err("sandbox workload cgroup is frozen for checkpointing".to_string());
        }
        let mut env = g.env_vars.clone();
        if !g.sandbox_id.is_empty() {
            env.insert("SANDBOX_ID".to_string(), g.sandbox_id.clone());
        }
        Ok(env)
    }

    pub fn enter_foreground_wait(&self) {
        if let Ok(mut g) = self.state.lock() {
            g.active_fg_waits += 1;
        }
    }

    pub fn leave_foreground_wait(&self) {
        if let Ok(mut g) = self.state.lock() {
            g.active_fg_waits = g.active_fg_waits.saturating_sub(1);
        }
    }

    pub fn current_sandbox_id(&self) -> String {
        self.state
            .lock()
            .map(|g| g.sandbox_id.clone())
            .unwrap_or_default()
    }
}
