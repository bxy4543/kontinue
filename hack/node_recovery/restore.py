import hashlib
import json
import secrets
import time

from . import cluster
from .cluster import (
    api,
    check_pager_heartbeat,
    create,
    eventually,
    http,
    kubectl,
    node_exec,
    owner,
    pod_on,
    prove_adoption,
    read_marker,
    recover_with_delayed_runtime,
    redis,
    start_marker,
)


def seed_damaged_core(origin, destination, snapshot):
    assert snapshot and "/" not in snapshot
    directory = "/var/lib/kontinue-arena/cas/snapshots/" + snapshot
    node_exec(destination, "mkdir", directory)
    expected = {}
    manifest_path = directory + "/kontinue-manifest.json"
    manifest = json.loads(node_exec(origin, "cat", manifest_path))
    expected_pages = hashlib.sha256(
        json.dumps(manifest["chunks"], sort_keys=True).encode()
    ).digest()
    next(chunk for chunk in manifest["chunks"] if not chunk.get("zeroChunk"))["blake3Hash"] = ""
    node_exec(
        destination,
        "sh",
        "-c",
        'umask 077 && cat > "$1"',
        "sh",
        manifest_path,
        data=json.dumps(manifest),
    )
    for name in ("checkpoint.img", "pages_meta.img"):
        path = directory + "/" + name
        size = node_exec(origin, "stat", "-c", "%s", path)
        assert int(size) > 0
        expected[path] = node_exec(origin, "sha256sum", path).split()[0]
        node_exec(destination, "truncate", "-s", size, path)
        assert node_exec(destination, "sha256sum", path).split()[0] != expected[path]
    return expected, expected_pages


def verify_page_cache_restore(sb, marker, node, rec, snapshot):
    root = "/var/lib/kontinue-arena/cas"
    cache = root + "/page-cache"

    def fetched_spans():
        trace = node_exec(
            node,
            "curl",
            "-fsS",
            "-H",
            "Authorization: Bearer " + cluster.trace_token,
            "http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot + "&limit=4096",
        )
        return {
            span["spanId"]: span["attributes"]["chunk.blake3"]
            for span in json.loads(trace)["spans"]
            if span.get("attributes", {}).get("chunk.source") == "s3_cas"
        }

    node_exec(
        node,
        "kontinue-runsc",
        "--root=/run/kontinue/runsc",
        "wait",
        "--restore",
        rec["containerId"],
    )
    before = fetched_spans()
    downloaded = set(before.values())
    assert downloaded, "expected pages from object storage with the origin offline"
    local = node_exec(
        node,
        "find",
        cache,
        "-mindepth",
        "2",
        "-maxdepth",
        "2",
        "-type",
        "f",
        "-name",
        "*.bin",
        "-printf",
        "%f\n",
    )
    cached = {name.removesuffix(".bin") for name in local.splitlines()}
    assert cached & downloaded, "destination never retained a downloaded page"
    absent = downloaded - cached
    manifest = json.loads(
        node_exec(node, "cat", root + "/snapshots/" + snapshot + "/kontinue-manifest.json")
    )
    lengths = {ch["blake3Hash"]: ch["length"] for ch in manifest["chunks"] if ch.get("blake3Hash")}
    block, blocks = map(int, node_exec(node, "stat", "-f", "-c", "%S %b", cache).split())
    if sum(lengths[h] for h in downloaded) > block * blocks:
        assert absent, "working set exceeds cache capacity"

    clone_id = "cache-clone-" + secrets.token_hex(6)
    try:
        _, clone = http(
            "/v1/sandboxes",
            "POST",
            {"sandboxId": clone_id, "snapshotId": snapshot, "idleTimeoutSeconds": 86400},
        )
        assert clone["currentNodeId"] == node and read_marker(clone) == marker
        _, clone_rec = owner(clone)
        node_exec(
            node,
            "kontinue-runsc",
            "--root=/run/kontinue/runsc",
            "wait",
            "--restore",
            clone_rec["containerId"],
        )
        after = fetched_spans()
        refetched = absent & {after[k] for k in after.keys() - before.keys()}
        if absent:
            assert refetched, "independent clone did not fetch an evicted page"
    finally:
        eventually(lambda: http("/v1/sandboxes/" + clone_id, "DELETE", expect=[204, 404]))

    child = api(sb, "/suspend", "POST")["snapshotId"]
    child_map = json.loads(
        node_exec(node, "cat", root + "/snapshots/" + child + "/kontinue-manifest.json")
    )
    assert child_map["parentSnapshotId"] == snapshot
    resumed = api(sb, "/resume", "POST")
    assert resumed["currentNodeId"] == node and resumed["arenaTier"] == "L2_NVME"
    assert read_marker(sb) == marker
    print(
        f"{len(downloaded)} unique pages from object storage, {len(downloaded & cached)} retained, "
        f"{len(refetched)} absent pages fetched again by the clone; child restored from L2",
        flush=True,
    )


def cross_node(memory_mib, lose_daemon, damage_core=False, check_page_cache=False):
    sb = create()
    try:
        restore_on_peer(sb, memory_mib, lose_daemon, damage_core, check_page_cache)
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb["sandboxId"], "DELETE", expect=[204, 404]))


def restore_on_peer(sb, memory_mib, lose_daemon, damage_core, check_page_cache):
    marker = start_marker(sb, memory_mib)
    origin, _ = owner(sb)
    snapshot = api(sb, "/suspend", "POST")["snapshotId"]
    expected_files = {}
    if damage_core:
        (destination,) = cluster.nodes - {origin, cluster.control}
        node_exec(destination, "mkdir", "-p", "/var/lib/kontinue-arena/cas/snapshots")
        expected_files, expected_pages = seed_damaged_core(origin, destination, snapshot)
    # Evict only the daemon from this dedicated test node so the next restore
    # cannot select the origin's materialized cache.
    label = "kontinue.sh/memory-ckpt-ready"
    kubectl("label", "node", origin, label + "-")
    try:

        def offline():
            assert not kubectl(
                "-n",
                "kontinue-system",
                "get",
                "pod",
                "-l",
                "app=kontinued",
                "--field-selector",
                "spec.nodeName=" + origin,
                "-o",
                "name",
            )

        eventually(offline)

        def peer_ready():
            assert not redis("GET", "kt:node:status:" + origin)
            (destination,) = cluster.nodes - {origin, cluster.control}
            check_pager_heartbeat(destination, True)

        eventually(peer_ready)
        start = time.monotonic()
        _, echo = http("/v1/process/exec", "POST", {"command": ["/bin/echo", "ready"]}, sb)
        wake_ms = (time.monotonic() - start) * 1000
        assert echo["exitCode"] == 0 and echo["stdout"].strip() == "ready"
        assert read_marker(sb) == marker
        verified_ms = (time.monotonic() - start) * 1000
        restored = api(sb)
        assert (
            restored["executionId"] == sb["executionId"] + 1
            and restored["arenaTier"] == "L3_ARENAFS"
        )
        node, rec = owner(sb)
        assert node != origin and rec["arenaFS"] is True, rec
        assert "fuse" in node_exec(node, "findmnt", "-n", "-T", rec["viewPath"], "-o", "FSTYPE")
        staging = "/var/lib/kontinue-arena/cas/staging/" + rec["viewPath"].rsplit("/", 1)[1]
        node_exec(node, "test", "-d", staging)
        for path, digest in expected_files.items():
            assert node_exec(node, "sha256sum", path).split()[0] == digest
        if expected_files:
            path = "/var/lib/kontinue-arena/cas/snapshots/" + snapshot + "/kontinue-manifest.json"
            chunks = json.loads(node_exec(node, "cat", path))["chunks"]
            assert (
                hashlib.sha256(json.dumps(chunks, sort_keys=True).encode()).digest()
                == expected_pages
            )
            print(
                "verified replacement of the damaged page map and both core cache files", flush=True
            )
        pid, digest = marker.split()
        print(
            f"{sb['sandboxId']} {origin} -> {node} guest PID {pid}, FUSE gateway wake through echo {wake_ms:.2f} ms, "
            f"through {memory_mib}MiB SHA256 {digest} {verified_ms:.2f} ms; "
            f"view preparation copied {restored['restoreViewCopiedBytes']} bytes",
            flush=True,
        )
        if check_page_cache:
            verify_page_cache_restore(sb, marker, node, rec, snapshot)
        if lose_daemon:
            node_exec(
                node,
                "kontinue-runsc",
                "--root=/run/kontinue/runsc",
                "wait",
                "--restore",
                rec["containerId"],
            )
            # Once all memory is resident the guest can also survive loss
            # of the FUSE owner. Require recovery from its disconnected view.
            pager, uid, _ = pod_on(node, "kontinue-arenafs")
            kubectl("-n", "kontinue-system", "delete", "pod", pager, "--timeout=90s")

            def new_pager():
                assert pod_on(node, "kontinue-arenafs")[1] != uid

            eventually(new_pager)
            prove_adoption(sb, marker, node, rec)
            recover_with_delayed_runtime(sb, node, rec, marker)
            assert api(sb, "/suspend", "POST")["snapshotId"]
            assert not node_exec(
                node,
                "awk",
                "-v",
                "p=" + rec["viewPath"],
                "$5 == p {print $5}",
                "/proc/self/mountinfo",
            )
            assert read_marker(sb) == marker, (
                "checkpoint after ArenaFS server exit changed guest memory"
            )
            assert api(sb)["executionId"] == rec["executionId"] + 1
        api(sb, method="DELETE")
        http("/v1/sandboxes/" + sb["sandboxId"], expect=[404])
        assert not node_exec(
            node, "awk", "-v", "p=" + rec["viewPath"], "$5 == p {print $5}", "/proc/self/mountinfo"
        )
        node_exec(node, "test", "!", "-e", rec["viewPath"])
        node_exec(node, "test", "!", "-e", staging)
        print("explicit delete removed the mount, view, staging and sandbox row", flush=True)
    finally:
        kubectl("label", "node", origin, label + "=true", "--overwrite")
        kubectl("-n", "kontinue-system", "rollout", "status", "ds/kontinued", "--timeout=90s")
