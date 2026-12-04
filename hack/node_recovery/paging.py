import json
import re
import secrets
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from . import cluster
from .cluster import (
    api,
    assert_failed,
    create,
    daemon,
    eventually,
    hold_assigned_restore,
    http,
    kubectl,
    node_exec,
    owner,
    pagers_on,
    pod_on,
    prove_adoption,
    read_marker,
    redis,
    restart,
    run,
    sql,
    start_marker,
    stopped_process,
)


def paging(lose_pager=False):
    sb = create()
    cordoned = False
    fifo = gate = opened = None
    try:
        marker = start_marker(sb, 96)
        origin, _ = owner(sb)
        (destination,) = cluster.nodes - {cluster.control, origin}
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", origin)
        cordoned = True
        snapshot = api(sb, "/suspend", "POST")["snapshotId"]
        assert re.fullmatch(r"[a-zA-Z0-9_-]+", snapshot)
        cas = "/var/lib/kontinue-arena/cas"
        mf = json.loads(
            node_exec(origin, "cat", f"{cas}/snapshots/{snapshot}/kontinue-manifest.json")
        )
        chunks = [c["blake3Hash"] for c in mf["chunks"] if not c.get("zeroChunk")]
        digest = chunks[len(chunks) // 2]
        assert re.fullmatch(r"[a-f0-9]{64}", digest)
        path = f"{cas}/cas/chunks/{digest[:4]}/{digest}.bin"
        gate = "/tmp/kontinue-page-" + secrets.token_hex(12)
        opened = gate + ".opened"
        # A FIFO holds one local cache read. Closing the writer returns an
        # empty chunk, which the real reader validates and refetches from CAS.
        node_exec(destination, "mkdir", "-p", path.rsplit("/", 1)[0])
        node_exec(destination, "mkfifo", "-m", "0600", path)
        fifo = path
        node_exec(destination, "touch", gate)
        run(
            "docker",
            "exec",
            "-d",
            destination,
            "timeout",
            "300",
            "sh",
            "-ec",
            'exec 3>"$1"; touch "$2"; while test -e "$3"; do sleep .1; done',
            "sh",
            fifo,
            opened,
            gate,
        )
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == destination and resumed["arenaTier"] == "L3_ARENAFS"
        node, rec = owner(sb)
        eventually(lambda: node_exec(node, "test", "-e", opened))
        page_pod = pod_on(node, "kontinue-arenafs")
        probe = "cat /tmp/paging-restart-proof"
        proof = secrets.token_hex(16)

        def shell(cmd):
            _, out = http("/v1/process/exec", "POST", {"command": ["/bin/sh", "-ec", cmd]}, sb)
            assert out["exitCode"] == 0
            return out.get("stdout", "").strip()

        def loading():
            p = subprocess.run(
                [
                    "docker",
                    "exec",
                    node,
                    "timeout",
                    "0.5",
                    "kontinue-runsc",
                    "--root=/run/kontinue/runsc",
                    "wait",
                    "--restore",
                    rec["containerId"],
                ],
                capture_output=True,
                timeout=5,
            )
            assert p.returncode == 124, (
                f"expected unfinished background restore, got {p.returncode}"
            )

        def adopted():
            route = json.loads(redis("GET", "kt:route:" + sb["sandboxId"]) or "{}")
            assert route.get("executionId") == rec["executionId"]
            assert redis("HGET", route["ownerKey"], "state") == "ready"
            assert owner(sb)[1]["containerId"] == rec["containerId"]
            assert shell(probe) == proof
            assert pod_on(node, "kontinue-arenafs") == page_pod
            loading()

        loading()
        shell("echo " + proof + " > /tmp/paging-restart-proof")
        if lose_pager:
            controller = pod_on(node, "kontinued")
            kubectl("-n", "kontinue-system", "delete", "pod", page_pod[0], "--timeout=90s")
            assert_failed(sb, "runsc instance is unavailable")
            assert pod_on(node, "kontinued") == controller
        else:
            restart(node)
            eventually(adopted)
            pod, uid, _ = pod_on(node, "kontinued")
            kubectl("-n", "kontinue-system", "delete", "pod", pod, "--wait=true", "--timeout=90s")

            def replaced():
                assert pod_on(node, "kontinued")[1] != uid

            eventually(replaced)
            eventually(adopted)
            node_exec(node, "rm", gate)
            node_exec(
                node,
                "kontinue-runsc",
                "--root=/run/kontinue/runsc",
                "wait",
                "--restore",
                rec["containerId"],
            )
            prove_adoption(sb, marker, node, rec, 96)
            assert shell(probe) == proof
            print(
                "one pending page survived controller SIGKILL and Pod replacement; original guest and pager verified",
                flush=True,
            )
    finally:
        if gate:
            node_exec(destination, "rm", "-f", gate)
        if fifo:
            node_exec(
                destination,
                "sh",
                "-ec",
                'if test -p "$1"; then rm "$1"; fi; rm -f "$2"',
                "sh",
                fifo,
                opened,
            )
        if cordoned:
            kubectl("uncordon", origin)
        api(sb, method="DELETE")
    view_id = rec["viewPath"].rsplit("/", 1)[1]
    for path in (rec["viewPath"], f"{cas}/staging/{view_id}", f"{cas}/page-views/{view_id}.json"):
        node_exec(node, "test", "!", "-e", path)


def pager_offline():
    sb = create()
    origin, _ = owner(sb)
    (destination,) = cluster.nodes - {cluster.control, origin}
    cordoned = False
    try:
        marker = start_marker(sb)
        assert kubectl("get", "node", origin, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", origin)
        cordoned = True
        api(sb, "/suspend", "POST")
        # Keep the paging outage in effect after unblocking activation.
        with ExitStack() as outage:
            with ThreadPoolExecutor(1) as pool:
                with hold_assigned_restore(sb["sandboxId"]) as selected:
                    request = pool.submit(
                        http, "/v1/sandboxes/" + sb["sandboxId"] + "/resume", "POST", expect=[503]
                    )
                    eventually(selected)
                    outage.enter_context(pagers_on(origin))
                status, _ = request.result()
            pending = api(sb)
            assert pending["state"] == "RESUMING" and pending["currentNodeId"] == destination
            _, rec = owner(sb)
            assert rec["phase"] == "retrying-page-mount"
            assert not redis("GET", "kt:route:" + sb["sandboxId"])
            restart(destination)

        def resumed():
            row = api(sb)
            assert row["state"] == "RUNNING"
            assert row["arenaTier"] == "L3_ARENAFS" and row["executionId"] == pending["executionId"]
            assert (
                row["carrierPodName"] == pending["carrierPodName"]
                and row["currentNodeId"] == destination
            )
            assert owner(sb)[1]["slot"] == rec["slot"]

        eventually(resumed)
        assert read_marker(sb) == marker
        print(
            f"offline pager returned HTTP {status}; the original reservation resumed after controller and pager replacement",
            flush=True,
        )
    finally:
        if cordoned:
            kubectl("uncordon", origin)
        eventually(lambda: http("/v1/sandboxes/" + sb["sandboxId"], "DELETE", expect=[204, 404]))


def pager_placement():
    sb = create()
    origin, _ = owner(sb)
    (destination,) = cluster.nodes - {origin, cluster.control}
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    try:
        marker = start_marker(sb, 32)
        api(sb, "/suspend", "POST")
        with pagers_on("offline-" + secrets.token_hex(8)):
            local = api(sb, "/resume", "POST")
            assert local["currentNodeId"] == origin and local["arenaTier"] == "L2_NVME"
            assert read_marker(sb) == marker
            snap = api(sb, "/suspend", "POST")["snapshotId"]
            assert re.fullmatch(r"[a-zA-Z0-9_-]+", snap)
            cas = "/var/lib/kontinue-arena/cas"
            mf = json.loads(
                node_exec(origin, "cat", f"{cas}/snapshots/{snap}/kontinue-manifest.json")
            )
            hashes = [c["blake3Hash"] for c in mf["chunks"] if not c.get("zeroChunk")]
            digest = hashes[len(hashes) // 2]
            assert re.fullmatch(r"[a-f0-9]{64}", digest)
            chunk = f"{cas}/cas/chunks/{digest[:4]}/{digest}.bin"
            held = chunk + ".held-" + secrets.token_hex(8)
            node_exec(origin, "ln", chunk, held)
            try:
                node_exec(origin, "rm", chunk)
                http("/v1/sandboxes/" + sb_id + "/resume", "POST", expect=[503])
                row = api(sb)
                assert row["state"] == "RESUMING" and not row.get("currentNodeId")
                life, assigned = sql(
                    f"SELECT payload_json->>'lifecycleId', payload_json ? 'pendingPlacement' "
                    f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'"
                ).split("|")
                assert life and assigned == "f" and not redis("GET", "kt:placement:" + life)
                assert not redis("GET", "kt:route:" + sb_id)
                with pagers_on(destination):

                    def resumed():
                        restored = api(sb)
                        assert (
                            restored["state"] == "RUNNING" and restored["arenaTier"] == "L3_ARENAFS"
                        )
                        assert (
                            restored["currentNodeId"] == destination
                            and restored["executionId"] == row["executionId"]
                        )

                    eventually(resumed)
                    assert read_marker(sb) == marker
                    # Release the guest before removing its only live pager.
                    api(sb, method="DELETE")
            finally:
                node_exec(
                    origin,
                    "sh",
                    "-ec",
                    'ln "$1" "$2" || cmp -s "$1" "$2"; rm "$1"',
                    "sh",
                    held,
                    chunk,
                )
        print(
            "full local restore succeeded without a pager; one missing chunk kept the next generation "
            "unassigned until the other node could serve its 32 MiB guest",
            flush=True,
        )
    finally:
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))


def pager_cancel():
    sb = create()
    sb_id = sb["sandboxId"]
    assert re.fullmatch(r"restart-[a-f0-9]+", sb_id)
    origin, _ = owner(sb)
    (destination,) = cluster.nodes - {cluster.control, origin}
    cordoned = False
    try:
        api(sb, "/suspend", "POST")
        assert kubectl("get", "node", destination, "-o", "jsonpath={.spec.unschedulable}") != "true"
        kubectl("cordon", destination)
        cordoned = True
        with pagers_on(destination), ThreadPoolExecutor(1) as pool:
            _, pid = daemon(origin)
            with stopped_process(origin, pid):
                # The live controller heartbeat still permits a local check. The
                # stopped process cannot answer its node RPC or start a guest.
                pending = pool.submit(
                    http, "/v1/sandboxes/" + sb_id + "/resume", "POST", expect=[409]
                )
                node_exec(
                    origin,
                    "timeout",
                    "2",
                    "sh",
                    "-ec",
                    """until ss -Hnt 'sport = :9090' | awk '$1=="ESTAB" && $2>0 {found=1} END {exit !found}'; do sleep .02; done""",
                )
                life, state, assigned = sql(
                    f"SELECT payload_json->>'lifecycleId', state, payload_json ? 'pendingPlacement' "
                    f"FROM kt_sandboxes WHERE sandbox_id='{sb_id}'"
                ).split("|")
                assert state == "RESUMING" and assigned == "f" and not pending.done()
                api(sb, method="DELETE")
                assert not sql(f"SELECT 1 FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
                assert not pending.done(), "local check returned before deletion completed"
            assert pending.result()[0] == 409
            assert not sql(f"SELECT 1 FROM kt_sandboxes WHERE sandbox_id='{sb_id}'")
            assert not redis("GET", "kt:placement:" + life)
            assert not redis("GET", "kt:route:" + sb_id)
            print(
                "deletion completed during the page check; the original resume returned HTTP 409 and left no reservation",
                flush=True,
            )
    finally:
        if cordoned:
            kubectl("uncordon", destination)
        eventually(lambda: http("/v1/sandboxes/" + sb_id, "DELETE", expect=[204, 404]))
