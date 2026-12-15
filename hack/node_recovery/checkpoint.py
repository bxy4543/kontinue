import base64
import hashlib
import json
import re
import secrets
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from . import cluster
from .cluster import (
    after_runtime_checkpoint,
    api,
    create,
    eventually,
    http,
    kubectl,
    node_exec,
    owner,
    read_marker,
    redis,
    restart,
    sql,
    start_marker,
    stopped_process,
)


def incomplete_capture():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, rec = owner(sb)
    (destination,) = cluster.nodes - {cluster.control, origin}
    assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
    try:
        marker = start_marker(sb)
        with after_runtime_checkpoint(origin, rec["containerId"], 'rm "$dir/pages_meta.img"'):
            http("/v1/sandboxes/" + sb_id + "/suspend", "POST", expect=[500, 502, 503])
            snapshot = sql(
                f"SELECT payload_json->>'pendingSnapshotId' FROM kt_sandboxes WHERE sandbox_id='{sb_id}'"
            )
            assert re.fullmatch(r"snap-susp-[a-f0-9]+", snapshot)
            assert api(sb)["state"] == "SUSPENDING"
            assert sql(f"SELECT count(*) FROM kt_snapshots WHERE snapshot_id='{snapshot}'") == "0"
            node_exec(
                origin,
                "test",
                "!",
                "-e",
                "/var/lib/kontinue-arena/cas/snapshots/" + snapshot + "/kontinue-manifest.json",
            )
            minio = kubectl(
                "-n",
                "kontinue-system",
                "get",
                "svc",
                "kontinue-minio",
                "-o",
                "jsonpath={.spec.clusterIP}",
            )
            uri = f"http://{minio}:9000/kontinue/snapshots/{snapshot}/kontinue-manifest.json"
            assert (
                node_exec(origin, "curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", uri)
                == "404"
            )
            # Suspend has drained the gateway. Probe ktd on the original Pod.
            ip = kubectl(
                "-n",
                sb["carrierPodNamespace"],
                "get",
                "pod",
                sb["carrierPodName"],
                "-o",
                "jsonpath={.status.podIP}",
            )

            def thawed():
                health = json.loads(
                    node_exec(origin, "curl", "-fsS", f"http://{ip}:49983/internal/health")
                )
                assert health["sandboxId"] == sb_id and health["executionId"] == rec["executionId"]
                assert health["initialized"] and not health["frozen"]

            eventually(thawed)

        def suspended():
            row = api(sb)
            assert (
                row["state"] == "SUSPENDED"
                and row["activeSnapshotId"] == snapshot
                and not row.get("currentSlotId")
            )

        eventually(suspended)
        kubectl("cordon", origin)
        try:
            restored = api(sb, "/resume", "POST")
            assert restored["currentNodeId"] == destination and read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(
            f"{snapshot} stayed unpublished with missing page metadata; the source thawed and "
            "the same capture retried and restored the original PID and 8 MiB checksum on its peer",
            flush=True,
        )
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def capture_scratch():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, rec = owner(sb)
    (destination,) = cluster.nodes - {cluster.control, origin}
    gate = "/tmp/kt-capture-" + secrets.token_hex(8)
    scratch = "/var/lib/kontinue-arena/cas/scratch"
    try:
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        marker = start_marker(sb, 32)
        (store,) = json.loads(
            kubectl("-n", "kontinue-system", "get", "pod", "-l", "app=kontinue-minio", "-o", "json")
        )["items"]
        store_node = store["spec"]["nodeName"]
        (status,) = [c for c in store["status"]["containerStatuses"] if c["name"] == "minio"]
        cid = status["containerID"].removeprefix("containerd://")
        assert re.fullmatch(r"[a-f0-9]{64}", cid)
        pid = json.loads(
            node_exec(
                store_node,
                "crictl",
                "--runtime-endpoint",
                "unix:///run/containerd/containerd.sock",
                "inspect",
                cid,
            )
        )["info"]["pid"]
        assert pid > 1 and node_exec(store_node, "cat", f"/proc/{pid}/comm") == "minio"

        action = f'''if [ -f "{gate}.hold" ]; then
            readlink /proc/$$/fd/3 > "{gate}.lease"
            echo "$dir" > "{gate}.path"
            while [ -f "{gate}.hold" ]; do sleep 0.1; done
        fi'''
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            after_runtime_checkpoint(origin, rec["containerId"], action),
        ):
            node_exec(origin, "touch", gate + ".hold")
            try:
                pending = pool.submit(
                    http,
                    f"/v1/sandboxes/{sb_id}/suspend",
                    "POST",
                    expect=[200, 409, 500, 502, 503, 504],
                )
                raw = eventually(lambda: node_exec(origin, "cat", gate + ".path"))
                snapshot = sql(
                    f"SELECT payload_json->>'pendingSnapshotId' FROM kt_sandboxes WHERE sandbox_id='{sb_id}'"
                )
                assert re.fullmatch(r"snap-susp-[a-f0-9]+", snapshot)
                lease = f"{scratch}/raw-captures/" + hashlib.sha256(snapshot.encode()).hexdigest()
                assert (
                    raw == lease + "/input" and node_exec(origin, "cat", gate + ".lease") == lease
                )
                node_exec(origin, "sh", "-ec", '! flock -n "$1" true', "sh", lease)
                raw_bytes = int(node_exec(origin, "stat", "-c", "%s", raw + "/pages.img"))
                assert raw_bytes >= 32 << 20, raw_bytes

                def staged():
                    query = "any(.[]; .sandboxId == $id and .stagedCheckpoint.result.manifest.snapshotId == $snap)"
                    node_exec(
                        origin,
                        "sh",
                        "-ec",
                        'jq -se --arg id "$1" --arg snap "$2" "$3" "$4"/ownership/*.json',
                        "sh",
                        sb_id,
                        snapshot,
                        query,
                        scratch,
                    )
                    node_exec(origin, "test", "!", "-e", raw)

                with stopped_process(store_node, pid):
                    node_exec(origin, "rm", gate + ".hold")
                    eventually(staged)
                    restart(origin)
                    staged()
                    eventually(lambda: node_exec(origin, "test", "!", "-e", lease))
            finally:
                node_exec(origin, "rm", "-f", gate + ".hold")
            pending.result()

        def suspended():
            row = api(sb)
            assert row["state"] == "SUSPENDED" and row["activeSnapshotId"] == snapshot

        eventually(suspended, timeout=120)
        kubectl("cordon", origin)
        try:
            assert api(sb, "/resume", "POST")["currentNodeId"] == destination
            assert read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(
            f"{snapshot} released {raw_bytes} raw page bytes during a store outage; the restarted worker "
            "published the staged capture and the peer restored the original PID and 32 MiB checksum",
            flush=True,
        )
    finally:
        node_exec(origin, "rm", "-f", gate + ".hold", gate + ".lease", gate + ".path")
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def reused_page_repair():
    sb = create()
    sb_id = sb["sandboxId"]
    origin, _ = owner(sb)
    (destination,) = cluster.nodes - {cluster.control, origin}
    assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
    minio = kubectl(
        "-n", "kontinue-system", "get", "svc", "kontinue-minio", "-o", "jsonpath={.spec.clusterIP}"
    )
    bucket = f"http://{minio}:9000/kontinue"

    def manifest(snap):
        assert re.fullmatch(r"snap-susp-[a-f0-9]+", snap)
        return json.loads(
            node_exec(origin, "curl", "-fsS", f"{bucket}/snapshots/{snap}/kontinue-manifest.json")
        )

    try:
        pattern = secrets.token_hex(32)
        marker = start_marker(sb, 32, pattern)
        parent = api(sb, "/suspend", "POST")["snapshotId"]
        counts = Counter(
            ch["blake3Hash"] for ch in manifest(parent)["chunks"] if ch.get("blake3Hash")
        )
        for digest, count in counts.most_common():
            if count < 2:
                raise RuntimeError("could not identify the guest marker in split pages")
            assert re.fullmatch(r"[a-f0-9]{64}", digest)
            key = f"cas/chunks/{digest[:4]}/{digest}.bin"
            uri = f"{bucket}/{key}"
            prefix = node_exec(
                origin, "sh", "-ec", 'curl -fsS --range 0-159 "$1" | base64 -w0', "sh", uri
            )
            if pattern.encode() in base64.b64decode(prefix):
                break
        else:
            raise RuntimeError("no reusable marker chunk")
        local = "/var/lib/kontinue-arena/cas/" + key
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == origin and read_marker(sb) == marker
        backup = local + ".drill-" + secrets.token_hex(8)
        node_exec(origin, "cp", local, backup)
        try:
            node_exec(
                origin,
                "sh",
                "-ec",
                'test "$(stat -c %s "$1")" = 2097152; dd if=/dev/zero of="$1" bs=2M count=1 status=none; '
                'curl -fsS -T "$1" "$2" >/dev/null',
                "sh",
                local,
                uri,
            )
            child = api(sb, "/suspend", "POST")["snapshotId"]
            mf = manifest(child)
            assert mf["parentSnapshotId"] == parent
            assert any(
                ch.get("blake3Hash") == digest and ch.get("reusedFromParent") for ch in mf["chunks"]
            )
            node_exec(
                origin,
                "sh",
                "-ec",
                'cmp "$1" "$2"; curl -fsS "$3" | cmp "$2" -',
                "sh",
                local,
                backup,
                uri,
            )
        except BaseException:
            node_exec(
                origin,
                "sh",
                "-ec",
                'cp "$2" "$1" && curl -fsS -T "$2" "$3" >/dev/null',
                "sh",
                local,
                backup,
                uri,
            )
            raise
        finally:
            node_exec(origin, "rm", backup)
        kubectl("cordon", origin)
        try:
            assert api(sb, "/resume", "POST")["currentNodeId"] == destination
            assert read_marker(sb) == marker
        finally:
            kubectl("uncordon", origin)
        print(
            f"{child} repaired identical-length corruption in a reused 2 MiB page on the source and "
            "in MinIO; the peer restored the original PID and 32 MiB checksum",
            flush=True,
        )
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def fingerprint():
    workers = cluster.nodes - {cluster.control}
    for node in workers:
        assert kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") != "true"
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin = sb["currentNodeId"]
    (destination,) = workers - {origin}
    try:
        marker = start_marker(sb, 32)
        snap = api(sb, "/suspend", "POST")
        snap_id, fp = snap["snapshotId"], snap["fingerprint"]
        assert re.fullmatch(r"[a-zA-Z0-9_-]+", snap_id)
        profile = fp["cpuProfileHash"]
        assert re.fullmatch(r"[a-f0-9]{64}", profile)
        path = f"/var/lib/kontinue-arena/cas/snapshots/{snap_id}/kontinue-manifest.json"
        assert json.loads(node_exec(origin, "jq", "-c", ".fingerprint", path)) == fp
        where = f"WHERE snapshot_id='{snap_id}'"
        assert json.loads(sql(f"SELECT fingerprint_json FROM kt_snapshots {where}")) == fp
        for node in workers:
            hb = json.loads(redis("GET", "kt:node:status:" + node))["fingerprint"]
            version = node_exec(node, "/usr/local/bin/kontinue-runsc", "--version").splitlines()[0]
            assert (
                hb == fp and version.startswith("runsc version ") and version == fp["runscVersion"]
            )
            arch = kubectl("get", "node", node, "-o", "jsonpath={.status.nodeInfo.architecture}")
            assert arch == fp["architecture"]
            if arch == "arm64":
                assert isinstance(fp.get("arm64NoPauth"), bool)

        kubectl("cordon", origin)
        try:
            sql(
                f"UPDATE kt_snapshots SET fingerprint_json=fingerprint_json-'cpuProfileHash' {where}"
            )
            try:
                http(f"/v1/sandboxes/{sb_id}/resume", "POST", expect=[503])
                waiting = api(sb)
                assert waiting["state"] == "RESUMING" and not waiting.get("currentNodeId")
                life, assigned = sql(
                    f"SELECT payload_json->>'lifecycleId', payload_json ? 'pendingPlacement' "
                    f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'"
                ).split("|")
                assert life and assigned == "f" and not redis("GET", "kt:placement:" + life)
                assert not redis("GET", "kt:route:" + sb_id)
            finally:
                sql(
                    f"UPDATE kt_snapshots SET fingerprint_json=jsonb_set(fingerprint_json, "
                    f"'{{cpuProfileHash}}', to_jsonb('{profile}'::text)) {where}"
                )

            def resumed():
                row = api(sb)
                assert row["state"] == "RUNNING" and row["executionId"] == waiting["executionId"]
                assert row["currentNodeId"] == destination and row["restoreMode"] == "memory"

            eventually(resumed)
            assert read_marker(sb) == marker
            print(
                f"{fp['runscVersion']} matched the worker heartbeats and checkpoint; "
                "missing CPU identity held placement until the same execution restored 32 MiB on its peer",
                flush=True,
            )
        finally:
            kubectl("uncordon", origin)
    finally:
        eventually(lambda: http(f"/v1/sandboxes/{sb_id}", "DELETE", expect=[204, 404]))
