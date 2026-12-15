use crate::{platform, KtdService};
use kt_protocol::{
    now_unix_nanos, FreezeRequest, FreezeResponse, HealthResponse, InitPayload, InitResponse,
};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

impl KtdService {
    pub fn health(&self) -> HealthResponse {
        let Ok(g) = self.state.lock() else {
            return HealthResponse {
                healthy: false,
                version: self.cfg.version.clone(),
                sandbox_id: String::new(),
                execution_id: 0,
                lifecycle_id: String::new(),
                frozen: false,
                initialized: false,
                uptime_millis: 0,
                clock_skew_nano: 0,
            };
        };
        HealthResponse {
            healthy: true,
            version: self.cfg.version.clone(),
            sandbox_id: g.sandbox_id.clone(),
            execution_id: g.execution_id,
            lifecycle_id: g.lifecycle_id.clone(),
            frozen: g.frozen,
            initialized: g.initialized,
            uptime_millis: self.started_at.elapsed().as_millis() as i64,
            clock_skew_nano: g.clock_skew_nano,
        }
    }

    pub fn freeze(&self, req: FreezeRequest) -> Result<FreezeResponse, String> {
        // A disconnected freeze request can still be draining guest I/O when
        // the controller sends its compensating thaw. Order both transitions.
        let _transition = self
            .checkpoint_transition
            .lock()
            .map_err(|_| "poisoned checkpoint lock")?;
        let start = Instant::now();
        let wait_ms = if req.wait_in_flight_timeout > 0 {
            req.wait_in_flight_timeout as u64
        } else {
            3_000
        };
        let timeout = Duration::from_millis(wait_ms);

        let active_procs = {
            let mut g = self.state.lock().map_err(|_| "poisoned state lock")?;
            let was_frozen = g.frozen;
            g.frozen = true;
            let deadline = Instant::now() + timeout;
            while g.in_flight_spawns > 0 {
                let now = Instant::now();
                if now >= deadline {
                    g.frozen = was_frozen;
                    return Err("workload operations are still in progress".into());
                }
                let (next_g, _) = self
                    .spawn_cv
                    .wait_timeout(g, deadline - now)
                    .map_err(|_| "condvar wait error")?;
                g = next_g;
            }
            g.procs.values().filter(|p| p.running).count()
        };

        let closed_conns = if req.drain_external_tcp {
            platform::close_external_established_tcp(self.cfg.control_port)
        } else {
            0
        };
        if req.sync_filesystems {
            platform::sync_filesystems();
        }
        platform::set_cgroup_freeze(&self.cfg.workload_cgroup_dir, true)?;

        Ok(FreezeResponse {
            frozen: true,
            synced: req.sync_filesystems,
            closed_external_conns: closed_conns,
            active_managed_procs: active_procs,
            quiesce_duration_micro: start.elapsed().as_micros() as i64,
        })
    }

    pub fn thaw(&self) -> Result<(), String> {
        let _transition = self
            .checkpoint_transition
            .lock()
            .map_err(|_| "poisoned checkpoint lock")?;
        let mut g = self.state.lock().map_err(|_| "poisoned state lock")?;
        platform::set_cgroup_freeze(&self.cfg.workload_cgroup_dir, false)?;
        g.frozen = false;
        Ok(())
    }

    pub fn apply_init(&self, payload: InitPayload) -> Result<InitResponse, (u16, String)> {
        let _transition = self
            .checkpoint_transition
            .lock()
            .map_err(|_| (500u16, "poisoned checkpoint lock".to_string()))?;
        let local_now = now_unix_nanos();
        // Keep health from observing the new identity before HeldInit finishes.
        let mut g = self
            .state
            .lock()
            .map_err(|_| (500u16, "poisoned state lock".to_string()))?;
        if payload.execution_id > 0 && payload.execution_id < g.execution_id {
            return Err((
                409,
                format!(
                    "stale executionId {} < current {}",
                    payload.execution_id, g.execution_id
                ),
            ));
        }
        g.initialized = false;
        if !payload.sandbox_id.is_empty() {
            g.sandbox_id = payload.sandbox_id.clone();
        }
        if payload.execution_id > 0 {
            g.execution_id = payload.execution_id;
        }
        if !payload.lifecycle_id.is_empty() {
            g.lifecycle_id = payload.lifecycle_id.clone();
        }
        if !payload.access_token.is_empty() {
            g.access_token = payload.access_token.clone();
        }
        for (k, v) in payload.env_vars {
            g.env_vars.insert(k, v);
        }
        if payload.wall_clock_unix_nano > 0 {
            g.clock_skew_nano = payload.wall_clock_unix_nano - local_now;
        }

        let seed = if payload.entropy_seed.is_empty() {
            format!("{}-{}", payload.sandbox_id, local_now).into_bytes()
        } else {
            payload.entropy_seed
        };
        let _ = platform::mix_kernel_entropy(&seed);

        let machine_id = if payload.machine_id.is_empty() {
            format!("{:032x}", local_now as u128 ^ 0xa5a5_5a5a_f0f0_0f0f)
        } else {
            payload.machine_id
        };
        let mut machine_id_updated = false;
        if !self.cfg.machine_id_path.is_empty() {
            let p = Path::new(&self.cfg.machine_id_path);
            if let Some(parent) = p.parent() {
                let _ = fs::create_dir_all(parent);
            }
            if fs::write(p, format!("{}\n", machine_id)).is_ok() {
                machine_id_updated = true;
            }
        }

        let hostname_updated = if !payload.hostname.is_empty() {
            platform::set_system_hostname(&payload.hostname).is_ok()
        } else {
            false
        };

        let thawed = !payload.skip_thaw;
        if thawed {
            g.frozen = true;
            platform::set_cgroup_freeze(&self.cfg.workload_cgroup_dir, false)
                .map_err(|e| (500u16, e))?;
            g.frozen = false;
        }
        g.initialized = true;

        let delta_ms = if payload.wall_clock_unix_nano > 0 {
            (payload.wall_clock_unix_nano - local_now) / 1_000_000
        } else {
            0
        };

        Ok(InitResponse {
            sandbox_id: payload.sandbox_id,
            execution_id: payload.execution_id,
            clock_delta_millis: delta_ms,
            thawed,
            machine_id_updated,
            hostname_updated,
        })
    }
}
