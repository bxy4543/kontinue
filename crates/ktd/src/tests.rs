use crate::{KtdConfig, KtdService};
use kt_protocol::{now_unix_nanos, ExecRequest, FreezeRequest, InitPayload};
use std::collections::BTreeMap;
use std::fs;
use std::time::{Duration, Instant};

#[test]
fn test_freeze_held_init_token_rotation_and_fencing() {
    let dir = std::env::temp_dir().join(format!("ktd-test-{}", now_unix_nanos()));
    let _ = fs::create_dir_all(&dir);
    let machine_id_file = dir.join("machine-id");
    let cgroup_dir = dir.join("cgroup");
    let _ = fs::create_dir_all(&cgroup_dir);
    let _ = fs::write(cgroup_dir.join("cgroup.freeze"), b"0\n");

    let svc = KtdService::new(KtdConfig {
        version: "0.1.0".to_string(),
        sandbox_id: "tpl-builder".to_string(),
        bootstrap_token: "boot-secret".to_string(),
        initial_access_token: "warmup-temp-token".to_string(),
        machine_id_path: machine_id_file.to_string_lossy().into_owned(),
        workload_cgroup_dir: cgroup_dir.to_string_lossy().into_owned(),
        control_port: 49983,
    });

    assert!(svc.verify_access("warmup-temp-token"));
    let res = svc
        .exec(ExecRequest {
            command: vec!["/bin/sh".into(), "-c".into(), "printf '%s' warm".into()],
            ..Default::default()
        })
        .expect("warmup exec");
    assert_eq!(res.stdout, "warm");

    // Freeze blocks new execs
    let f_res = svc
        .freeze(FreezeRequest {
            reason: "checkpoint".into(),
            drain_external_tcp: true,
            sync_filesystems: true,
            wait_in_flight_timeout: 500,
        })
        .expect("freeze");
    assert!(f_res.frozen);
    assert_eq!(
        fs::read_to_string(cgroup_dir.join("cgroup.freeze")).unwrap_or_default(),
        "1\n"
    );
    assert!(svc
        .exec(ExecRequest {
            command: vec!["/bin/sh".into(), "-c".into(), "true".into()],
            ..Default::default()
        })
        .is_err());

    // HeldInit rotates token, injects env secrets, updates machine-id, and thaws
    let mut env = BTreeMap::new();
    env.insert("TENANT_KEY".to_string(), "sk-live-999".to_string());
    let init_res = svc
        .apply_init(InitPayload {
            sandbox_id: "sbx-prod-1".into(),
            execution_id: 3,
            lifecycle_id: "life-1".into(),
            hostname: "sbx-prod-1".into(),
            machine_id: String::new(),
            access_token: "tenant-token-v3".into(),
            env_vars: env,
            entropy_seed: b"seed-bytes-12345".to_vec(),
            wall_clock_unix_nano: now_unix_nanos() + 5_000_000_000,
            skip_thaw: false,
        })
        .expect("apply_init");
    assert!(init_res.thawed);
    assert!(init_res.machine_id_updated);
    let health = svc.health();
    assert!(health.initialized);
    assert_eq!(health.execution_id, 3);
    assert_eq!(health.lifecycle_id, "life-1");
    assert!(!svc.verify_access("warmup-temp-token"));
    assert!(svc.verify_access("tenant-token-v3"));

    let live_exec = svc
        .exec(ExecRequest {
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "printf '%s|%s' \"$SANDBOX_ID\" \"$TENANT_KEY\"".into(),
            ],
            ..Default::default()
        })
        .expect("post-restore exec");
    assert_eq!(live_exec.stdout, "sbx-prod-1|sk-live-999");

    // Stale ExecutionID (< 3) must be rejected with 409
    let stale = svc.apply_init(InitPayload {
        sandbox_id: "sbx-prod-1".into(),
        execution_id: 2,
        access_token: "hijack".into(),
        ..Default::default()
    });
    assert_eq!(stale.expect_err("stale rejected").0, 409);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn failed_transitions_preserve_guest_admission_and_health() {
    let dir = std::env::temp_dir().join(format!("ktd-transition-{}", now_unix_nanos()));
    fs::create_dir_all(&dir).unwrap();
    let freezer = dir.join("cgroup.freeze");
    fs::write(&freezer, b"0").unwrap();
    let svc = KtdService::new(KtdConfig {
        version: String::new(),
        sandbox_id: "source".into(),
        bootstrap_token: "boot".into(),
        initial_access_token: "access".into(),
        machine_id_path: String::new(),
        workload_cgroup_dir: dir.to_string_lossy().into_owned(),
        control_port: 49983,
    });
    let request = FreezeRequest {
        wait_in_flight_timeout: 1,
        ..Default::default()
    };
    svc.state.lock().unwrap().in_flight_spawns = 1;
    assert!(svc.freeze(request.clone()).is_err());
    assert!(!svc.health().frozen);
    svc.state.lock().unwrap().in_flight_spawns = 0;
    svc.freeze(request).unwrap();

    // A directory at the control file produces a write error even as root.
    fs::remove_file(&freezer).unwrap();
    fs::create_dir(&freezer).unwrap();
    assert!(svc.thaw().is_err());
    assert!(svc.health().frozen);
    let init = InitPayload {
        sandbox_id: "restored".into(),
        execution_id: 2,
        ..Default::default()
    };
    assert!(svc.apply_init(init.clone()).is_err());
    let health = svc.health();
    assert!(health.frozen && !health.initialized);
    fs::remove_dir(&freezer).unwrap();
    fs::write(&freezer, b"1").unwrap();
    assert!(svc.apply_init(init).unwrap().thawed);
    let health = svc.health();
    assert!(health.initialized && !health.frozen);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn exec_timeout_does_not_wait_for_child_output() {
    let svc = KtdService::new(KtdConfig {
        version: "0.1.0".to_string(),
        sandbox_id: "timeout-test".to_string(),
        bootstrap_token: "boot".to_string(),
        initial_access_token: "access".to_string(),
        machine_id_path: String::new(),
        workload_cgroup_dir: String::new(),
        control_port: 49983,
    });
    let started = Instant::now();
    let result = svc
        .exec(ExecRequest {
            command: vec!["/bin/sh".into(), "-c".into(), "sleep 5".into()],
            timeout_ms: 50,
            ..Default::default()
        })
        .expect("timed command");
    assert!(result.timed_out);
    assert_eq!(result.exit_code, 124);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[cfg(unix)]
mod supervision {
    use super::*;
    use kt_protocol::{ExecResponse, ProcessLogsResponse};
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::thread;
    // Exercise the production wait and cancellation paths with local child
    // processes, independently of the guest's privileged spawn setup.
    fn supervise_test_command(
        script: &str,
        background: bool,
        timeout_ms: i64,
    ) -> (Arc<KtdService>, ExecResponse) {
        use std::os::unix::process::CommandExt;

        let svc = KtdService::new(KtdConfig {
            version: String::new(),
            sandbox_id: "test".into(),
            bootstrap_token: String::new(),
            initial_access_token: String::new(),
            machine_id_path: String::new(),
            workload_cgroup_dir: String::new(),
            control_port: 0,
        });
        let req = ExecRequest {
            command: vec!["/bin/sh".into(), "-c".into(), script.into()],
            background,
            timeout_ms,
            ..Default::default()
        };
        let child = Command::new(&req.command[0])
            .args(&req.command[1..])
            .process_group(0)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        svc.enter_foreground_wait();
        let result = svc.supervise_child(req, child, Instant::now(), 0).unwrap();
        (svc, result)
    }

    fn wait_for_logs(svc: &KtdService, pid: u32) -> ProcessLogsResponse {
        let start = Instant::now();
        loop {
            let logs = svc.process_logs(pid).unwrap();
            if !logs.running {
                return logs;
            }
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "process still running"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn supervise_cancellation_does_not_block_on_waiter() {
        let (svc, p) = supervise_test_command("sleep 5", true, 0);
        thread::sleep(Duration::from_millis(80));
        let start = Instant::now();
        svc.kill_process(p.pid).unwrap();
        assert!(start.elapsed() < Duration::from_secs(1));
        let logs = wait_for_logs(&svc, p.pid);
        assert_eq!(logs.exit_code, 128 + libc::SIGKILL);
        assert!(!logs.timed_out);
    }

    #[test]
    fn supervise_timeout_and_natural_exit_are_distinct() {
        let (svc, p) = supervise_test_command("sleep 5", true, 50);
        let logs = wait_for_logs(&svc, p.pid);
        assert_eq!(logs.exit_code, 124);
        assert!(logs.timed_out);
        let (svc, p) = supervise_test_command("exit 124", true, 0);
        let logs = wait_for_logs(&svc, p.pid);
        assert_eq!(logs.exit_code, 124);
        assert!(!logs.timed_out);
        let (_, p) = supervise_test_command("sleep 5", false, 50);
        assert_eq!(p.exit_code, 124);
        assert!(p.timed_out);
    }

    #[test]
    fn supervise_reports_signal_exit() {
        let (_, p) = supervise_test_command("kill -TERM $$", false, 0);
        assert_eq!(p.exit_code, 128 + libc::SIGTERM);
        assert!(!p.timed_out);
    }
}
