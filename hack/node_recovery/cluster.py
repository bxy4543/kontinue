import base64
import json
import re
import secrets
import subprocess
import time
from contextlib import contextmanager
from datetime import datetime


def run(*command, data=None):
    result = subprocess.run(command, input=data, text=True, capture_output=True, timeout=120)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout.strip()


def kubectl(*command):
    return run(
        "kubectl", "--kubeconfig", args.kubeconfig, "--context", "kind-" + args.cluster, *command
    )


def node_exec(node, *command, data=None):
    assert node in nodes, node
    return run("docker", "exec", "-i", node, *command, data=data)


def http(path, method="GET", body=None, sandbox=None, expect=None):
    port = 30080 if sandbox else 30081
    headers = ["-H", "Content-Type: application/json"]
    if sandbox:
        headers += [
            "-H",
            "X-Kontinue-Sandbox-ID: " + sandbox["sandboxId"],
            "-H",
            "X-Kontinue-Token: " + sandbox["accessToken"],
        ]
    else:
        headers += ["-H", "Authorization: Bearer " + tenant_token]
    raw = node_exec(
        control,
        "curl",
        "-sS",
        "--max-time",
        "100",
        "-w",
        "\n%{http_code}",
        "-X",
        method,
        *headers,
        *(["--data-binary", "@-"] if body else []),
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(body) if body else None,
    )
    raw_body, status = raw.rsplit("\n", 1) if "\n" in raw else ("", raw)
    status = int(status)
    if expect is None and not 200 <= status < 300:
        raise RuntimeError(f"{method} {path}: {status} {raw_body}")
    if expect is not None:
        assert status in expect, (path, status)
    return status, json.loads(raw_body) if status < 300 and raw_body.startswith("{") else {}


def eventually(fn, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return fn()
        except (AssertionError, RuntimeError) as err:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"timed out: {err}") from err
            time.sleep(1)


def create():
    sandbox_id = "restart-" + secrets.token_hex(6)
    _, sb = http(
        "/v1/sandboxes",
        "POST",
        {"sandboxId": sandbox_id, "baseImage": args.base_image, "idleTimeoutSeconds": 86400},
    )
    return sb


def api(sb, action="", method="GET"):
    return http("/v1/sandboxes/" + sb["sandboxId"] + action, method)[1]


def execute(sb, code, background=False):
    _, result = http(
        "/v1/process/exec",
        "POST",
        {"command": ["python3", "-c", code], "background": background},
        sb,
    )
    assert result["exitCode"] == 0, result.get("stderr")
    return result.get("stdout", "").strip()


def start_marker(sb, memory_mib=8, pattern=None):
    # Recompute the digest for each request so the destination must fault in the entire buffer.
    size = memory_mib * 1024 * 1024
    memory = (
        f"os.urandom({size})" if pattern is None else f"{pattern.encode()!r}*{size // len(pattern)}"
    )
    execute(
        sb,
        f"""import hashlib,os,socket
pages={memory}
sock=socket.socket()
sock.bind(('127.0.0.1',23465))
sock.listen()
while True:
 conn,_=sock.accept()
 conn.sendall((str(os.getpid()) + " " + hashlib.sha256(pages).hexdigest()).encode())
 conn.close()""",
        True,
    )
    return eventually(lambda: read_marker(sb))


def read_marker(sb):
    return execute(
        sb,
        "import socket; s=socket.create_connection(('127.0.0.1',23465),2); s.settimeout(75); print(s.makefile().read())",
    )


def owner(sb):
    node = api(sb)["currentNodeId"]
    # Return only public identity fields, excluding the journal credential.
    raw = node_exec(
        node,
        "sh",
        "-c",
        """jq -cs --arg id "$1" '[.[]|select(.sandboxId==$id)|{phase,containerId,slot:.slot.slotId,viewPath,arenaFS:.view.arenaFs,executionId,failureReason}]' /var/lib/kontinue-arena/cas/scratch/ownership/*.json""",
        "sh",
        sb["sandboxId"],
    )
    owners = json.loads(raw)
    assert len(owners) == 1, owners
    return node, owners[0]


def daemon(node):
    endpoint = ["crictl", "--runtime-endpoint", "unix:///run/containerd/containerd.sock"]
    cid = node_exec(node, *endpoint, "ps", "--name", "^kontinued$", "-q")
    assert cid and "\n" not in cid, cid
    pid = json.loads(node_exec(node, *endpoint, "inspect", cid))["info"]["pid"]
    assert pid > 1 and node_exec(node, "readlink", f"/proc/{pid}/exe") == "/usr/local/bin/service"
    return cid, pid


def restart(node):
    before, pid = daemon(node)
    node_exec(node, "kill", "-KILL", str(pid))

    def replaced():
        after, _ = daemon(node)
        assert before != after
        node_exec(node, "curl", "-fsS", "http://127.0.0.1:8082/healthz")
        return after

    # Repeated SIGKILL on the same Pod can reach kubelet's five-minute restart backoff.
    after = eventually(replaced, timeout=360)
    print(f"{node} kontinued {before} -> {after}", flush=True)


def redis(*command):
    return kubectl(
        "-n",
        "kontinue-system",
        "exec",
        "deploy/kontinue-redis",
        "--",
        "redis-cli",
        "--raw",
        *command,
    )


def check_pager_heartbeat(node, available):
    hb = json.loads(redis("GET", "kt:node:status:" + node) or "{}")
    assert hb.get("remoteMemoryRestore") is available, node


def worker_events(node):
    pod = kubectl(
        "-n",
        "kontinue-system",
        "get",
        "pods",
        "-l",
        "app=kontinued",
        "--field-selector",
        "spec.nodeName=" + node,
        "-o",
        "name",
    )
    for line in kubectl("-n", "kontinue-system", "logs", pod).splitlines():
        if line.startswith("{"):
            yield json.loads(line)


def prove_adoption(sb, marker, node, initial, memory_mib=8):
    def check():
        assert read_marker(sb) == marker, "guest RAM marker changed"
        route = json.loads(redis("GET", "kt:route:" + sb["sandboxId"]) or "{}")
        assert route.get("ownerKey") and route["executionId"] == initial["executionId"], route
        assert redis("HGET", route["ownerKey"], "state") == "ready"
        assert any(
            event.get("msg") == "adopted slot"
            and event.get("slot_id") == initial["slot"]
            and event.get("sandbox_id") == sb["sandboxId"]
            and event.get("execution_id") == initial["executionId"]
            and event.get("container_id") == initial["containerId"]
            for event in worker_events(node)
        )

    eventually(check)
    assert owner(sb)[1]["containerId"] == initial["containerId"]
    pid, value = marker.split()
    print(
        f"{sb['sandboxId']} generation {initial['executionId']} runsc {initial['containerId']} "
        f"guest PID {pid} before/after {memory_mib}MiB guest memory SHA256 {value}",
        flush=True,
    )


@contextmanager
def stopped_process(node, pid):
    pid = str(pid)
    stamp = node_exec(node, "awk", "{print $22}", f"/proc/{pid}/stat")

    def signal(sig):
        script = """test "$(awk '{print $22}' "/proc/$1/stat")" = "$2" && kill "-$3" "$1" """
        node_exec(node, "sh", "-ec", script, "sh", pid, stamp, sig)

    signal("STOP")
    try:
        yield
    finally:
        signal("CONT")


def recover_with_delayed_runtime(sb, node, rec, marker):
    peer = create()
    try:
        peer_node, peer_rec = owner(peer)
        assert peer_node == node
        peer_marker = start_marker(peer)
        cid = rec["containerId"]
        state = json.loads(
            node_exec(node, "kontinue-runsc", "--root=/run/kontinue/runsc", "state", cid)
        )
        assert state["id"] == cid and state["status"] == "running" and state["pid"] > 1
        assert state["bundle"] == "/var/lib/kontinue-arena/bundles/" + cid
        with stopped_process(node, state["pid"]):
            restart(node)
            prove_adoption(peer, peer_marker, node, peer_rec)

            def withheld():
                assert any(
                    event.get("msg") == "reconcile slot" and event.get("slot_id") == rec["slot"]
                    for event in worker_events(node)
                )
                assert not redis("GET", "kt:route:" + sb["sandboxId"])
                assert api(sb)["state"] == "RUNNING"

            eventually(withheld)
            assert read_marker(peer) == peer_marker
        prove_adoption(sb, marker, node, rec)
    finally:
        api(peer, method="DELETE")


def assert_failed(sb, reason):
    def check():
        state = api(sb)
        assert state["state"] == "FAILED" and state.get("failureCode") == "sandbox_failed", (
            state["state"],
            state.get("failureCode"),
        )
        assert state.get("failureReason") == "sandbox execution failed", state.get("failureReason")
        assert not redis("GET", "kt:route:" + sb["sandboxId"])

    eventually(check)
    for _ in range(3):
        status, _ = http(
            "/v1/process/exec",
            "POST",
            {"command": ["echo", "should-not-forward"]},
            sb,
            expect=range(400, 600),
        )
    rows = kubectl(
        "-n",
        "kontinue-system",
        "exec",
        "deploy/kontinue-postgres",
        "--",
        "psql",
        "-U",
        "kontinue",
        "-d",
        "kontinue",
        "-At",
        "-c",
        "SELECT sandbox_id,state,payload_json->>'failureReason' FROM kt_sandboxes WHERE state='FAILED'",
    )
    assert any(
        row.startswith(sb["sandboxId"] + "|FAILED|") and reason in row for row in rows.splitlines()
    )
    node, rec = owner(sb)
    assert rec["phase"] == "lost", rec
    print(
        f"{sb['sandboxId']} {node} {rec['containerId']} FAILED {reason}; PostgreSQL row verified; Redis route absent; gateway HTTP {status}",
        flush=True,
    )


def checkpoint_trace(node, pod, snapshot):
    def spans(url, *curl_options):
        return json.loads(node_exec(node, "curl", "-fsS", *curl_options, url))["spans"]

    def one(rows, name):
        matches = [r for r in rows if r["name"] == name]
        assert len(matches) == 1, (name, len(matches))
        return matches[0]

    by_snapshot = spans(
        "http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot,
        "-H",
        "Authorization: Bearer " + trace_token,
    )
    execute = one(by_snapshot, "hydrator.execute_checkpoint")
    driver = one(by_snapshot, "hydrator.driver_checkpoint")
    ingest = one(by_snapshot, "arena.ingest_checkpoint")
    upload = one(by_snapshot, "arena.upload_snapshot")
    shim = one(
        spans(
            "http://localhost/debug/traces?trace_id=" + execute["traceId"],
            "--unix-socket",
            "/run/kontinue/cri-shim-admin.sock",
        ),
        "crishim.checkpoint_container",
    )
    api_rows = spans(
        "http://127.0.0.1:30081/debug/traces?limit=4096",
        "-H",
        "Authorization: Bearer " + trace_token,
    )
    # The Kubelet starts its own CRI trace. Match this unique Carrier and capture interval.
    kubelet = one(
        [
            r
            for r in api_rows
            if r.get("attributes", {}).get("k8s.pod") == pod
            and datetime.fromisoformat(r["startTime"])
            <= datetime.fromisoformat(execute["startTime"])
            and datetime.fromisoformat(r["endTime"]) >= datetime.fromisoformat(execute["endTime"])
        ],
        "kubelet.checkpoint_api",
    )
    archive = shim["attributes"]["cri.location"]
    assert pod in archive
    entries = node_exec(node, "tar", "-tf", archive).splitlines()
    assert entries == ["kontinue-descriptor.json", "kontinue-manifest.json"], entries
    for entry in entries:
        assert (
            node_exec(
                node, "sh", "-ec", 'tar -xOf "$1" "$2" | jq -er .snapshotId', "sh", archive, entry
            )
            == snapshot
        )
    print(
        "checkpoint "
        + json.dumps(
            {
                "snapshot": snapshot,
                "pod": pod,
                "apiTrace": kubelet["traceId"],
                "nodeTrace": execute["traceId"],
                "ms": {
                    r["name"]: r["durationMs"]
                    for r in (kubelet, shim, execute, driver, ingest, upload)
                },
            }
        ),
        flush=True,
    )


def pod_on(node, app):
    raw = kubectl(
        "-n",
        "kontinue-system",
        "get",
        "pod",
        "-l",
        "app=" + app,
        "--field-selector",
        "spec.nodeName=" + node,
        "-o",
        "json",
    )
    pods = [p for p in json.loads(raw)["items"] if not p["metadata"].get("deletionTimestamp")]
    assert len(pods) == 1
    pod = pods[0]
    states = pod["status"].get("containerStatuses", [])
    assert len(states) == 1
    state = states[0]
    assert state["ready"]
    return pod["metadata"]["name"], pod["metadata"]["uid"], state["containerID"]


def sql(query):
    return kubectl(
        "-n",
        "kontinue-system",
        "exec",
        "deploy/kontinue-postgres",
        "--",
        "psql",
        "-U",
        "kontinue",
        "-d",
        "kontinue",
        "-v",
        "ON_ERROR_STOP=1",
        "-Atc",
        query,
    )


@contextmanager
def pagers_on(hostname):
    scope = ["-n", "kontinue-system"]
    ds = json.loads(kubectl(*scope, "get", "ds/kontinue-arenafs", "-o", "json"))
    selector = ds["spec"]["template"]["spec"]["nodeSelector"]
    path = "/spec/template/spec/nodeSelector"
    limited = {**selector, "kubernetes.io/hostname": hostname}

    def replace(old, new):
        kubectl(
            *scope,
            "patch",
            "ds/kontinue-arenafs",
            "--type=json",
            "-p",
            json.dumps(
                [
                    {"op": "test", "path": path, "value": old},
                    {"op": "replace", "path": path, "value": new},
                ]
            ),
        )

    def reported(expected):
        for node in nodes - {control}:
            want = expected.get("kubernetes.io/hostname", node) == node
            count = kubectl(
                *scope,
                "get",
                "pod",
                "-l",
                "app=kontinue-arenafs",
                "--field-selector",
                "spec.nodeName=" + node,
                "-o",
                "name",
            )
            assert bool(count) == want
            check_pager_heartbeat(node, want)

    replace(selector, limited)
    try:
        eventually(lambda: reported(limited))
        yield
    finally:
        replace(limited, selector)
        eventually(lambda: reported(selector))


@contextmanager
def hold_assigned_restore(sandbox_id):
    # Selection and activation intent commit together. A sequence is visible across
    # transactions, so the drill can stop the pager after selection and before commit.
    assert re.fullmatch(r"restart-[a-f0-9]+", sandbox_id)
    trigger = "hold_restore_" + secrets.token_hex(6)
    sql(f"""CREATE SEQUENCE {trigger}_gate;
        CREATE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE deadline timestamptz := clock_timestamp() + interval '80 seconds';
        BEGIN
            PERFORM nextval('{trigger}_gate');
            WHILE (SELECT last_value FROM {trigger}_gate) < 3 LOOP
                IF clock_timestamp() > deadline THEN RAISE EXCEPTION 'pager drill timed out'; END IF;
                PERFORM pg_sleep(0.05);
            END LOOP;
            RETURN NEW;
        END $$;
        CREATE TRIGGER {trigger} BEFORE UPDATE ON kt_sandboxes FOR EACH ROW
        WHEN (NEW.sandbox_id='{sandbox_id}' AND NEW.payload_json ? 'pendingPlacement')
        EXECUTE FUNCTION {trigger}();""")

    def selected():
        assert sql(f"SELECT is_called FROM {trigger}_gate") == "t"

    try:
        yield selected
    finally:
        sql(f"SELECT setval('{trigger}_gate', 3)")
        sql(
            f"DROP TRIGGER {trigger} ON kt_sandboxes; DROP FUNCTION {trigger}(); DROP SEQUENCE {trigger}_gate"
        )


@contextmanager
def after_runtime_checkpoint(node, container, action):
    assert re.fullmatch(r"[a-zA-Z0-9_-]+", container)
    binary = "/usr/local/bin/kontinue-runsc"
    backup = binary + ".drill-" + secrets.token_hex(8)
    # Only alter a completed capture for this disposable sandbox. All other
    # runtime calls on the worker continue to run the original binary.
    wrapper = f"""#!/bin/sh
set -eu
dir=
id=
for arg in "$@"; do
    case "$arg" in --image-path=*) dir=${{arg#--image-path=}};; esac
    id=$arg
done
if [ "$id" = '{container}' ] && [ -n "$dir" ]; then
    '{backup}' "$@"
    {action}
    exit 0
fi
exec '{backup}' "$@"
"""
    node_exec(node, "sh", "-ec", 'ln "$1" "$2"', "sh", binary, backup)
    try:
        node_exec(
            node,
            "sh",
            "-ec",
            'cat > "$2.new"; chmod 0755 "$2.new"; mv "$2.new" "$1"',
            "sh",
            binary,
            backup,
            data=wrapper,
        )
        yield
    finally:
        node_exec(node, "sh", "-ec", 'mv -f "$2" "$1"; rm -f "$2.new"', "sh", binary, backup)


def configure(options):
    global args, nodes, control, tenant_token, trace_token
    args = options
    nodes = set(run("kind", "get", "nodes", "--name", args.cluster).split())
    control = args.cluster + "-control-plane"
    assert control in nodes and args.cluster != "kontinue-dev"
    for node in nodes:
        assert (
            run(
                "docker",
                "inspect",
                "--format",
                '{{index .Config.Labels "io.x-k8s.kind.cluster"}}',
                node,
            )
            == args.cluster
        )
    secret = kubectl(
        "-n",
        "kontinue-system",
        "get",
        "secret",
        "kontinue-api-credentials",
        "-o",
        r"jsonpath={.data.tenants\.json}",
    )
    local_keys = json.loads(base64.b64decode(secret))["local"]
    tenant_token = local_keys[0]
    trace_token = base64.b64decode(
        kubectl(
            "-n",
            "kontinue-system",
            "get",
            "secret",
            "kontinue-api-credentials",
            "-o",
            "jsonpath={.data.trace-token}",
        )
    ).decode()
