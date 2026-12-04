import json
import secrets

from . import cluster
from .cluster import (
    api,
    assert_failed,
    check_pager_heartbeat,
    checkpoint_trace,
    create,
    eventually,
    execute,
    http,
    kubectl,
    node_exec,
    owner,
    prove_adoption,
    read_marker,
    restart,
    start_marker,
)


def live():
    sb = create()
    marker = start_marker(sb)
    node, rec = owner(sb)
    restart(node)
    prove_adoption(sb, marker, node, rec)
    snap = api(sb, "/suspend", "POST")
    assert snap["snapshotId"] and api(sb)["state"] == "SUSPENDED"
    checkpoint_trace(node, sb["carrierPodName"], snap["snapshotId"])
    resumed = api(sb, "/resume", "POST")
    assert resumed["arenaTier"] == "L2_NVME" and resumed["restoreViewCopiedBytes"] > 0, resumed.get(
        "arenaTier"
    )
    print(f"L2 materialized {resumed['restoreViewCopiedBytes']} bytes", flush=True)
    node, rec = owner(sb)
    assert rec["viewPath"] and rec["arenaFS"] is False, rec
    assert read_marker(sb) == marker, "checkpoint/resume changed RAM"
    restart(node)
    prove_adoption(sb, marker, node, rec)
    api(sb, method="DELETE")
    assert (
        rec["containerId"]
        not in node_exec(
            node, "kontinue-runsc", "--root=/run/kontinue/runsc", "list", "--quiet"
        ).split()
    )
    node_exec(node, "test", "!", "-e", rec["viewPath"])
    print(
        f"snapshot {snap['snapshotId']}; adopted materialized view and runtime released", flush=True
    )


def missing():
    sb = create()
    assert execute(sb, "print(42)") == "42"
    node, rec = owner(sb)
    node_exec(
        node,
        "kontinue-runsc",
        "--root=/run/kontinue/runsc",
        "delete",
        "--force",
        rec["containerId"],
    )
    restart(node)
    assert_failed(sb, "runsc instance is unavailable")
    api(sb, method="DELETE")


def cordon():
    workers = cluster.nodes - {cluster.control}
    assert len(workers) == 2
    for node in workers:
        assert kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}") != "true"
        eventually(lambda worker=node: check_pager_heartbeat(worker, True))
    sb = create()
    waiting = "maintenance-" + secrets.token_hex(6)
    cordoned = set()
    try:
        marker = start_marker(sb, 32)
        origin, _ = owner(sb)
        (destination,) = workers - {origin}
        kubectl("cordon", origin)
        cordoned.add(origin)
        assert read_marker(sb) == marker
        snapshot = api(sb, "/suspend", "POST")["snapshotId"]
        resumed = api(sb, "/resume", "POST")
        assert resumed["currentNodeId"] == destination and resumed["arenaTier"] == "L3_ARENAFS"
        assert read_marker(sb) == marker
        trace = node_exec(
            destination,
            "curl",
            "-fsS",
            "-H",
            "Authorization: Bearer " + cluster.trace_token,
            "http://127.0.0.1:8082/debug/traces?snapshot_id=" + snapshot + "&limit=4096",
        )
        hashes = {
            r["attributes"]["chunk.blake3"]
            for r in json.loads(trace)["spans"]
            if r.get("attributes", {}).get("chunk.source") == "p2p_peer"
        }
        assert hashes, "restored guest never read the reachable origin's unique memory chunks"
        kubectl("cordon", destination)
        cordoned.add(destination)
        http(
            "/v1/sandboxes",
            "POST",
            {"sandboxId": waiting, "baseImage": cluster.args.base_image},
            expect=[503],
        )
        assert read_marker(sb) == marker
        kubectl("uncordon", origin)
        cordoned.remove(origin)

        def placed():
            row = api({"sandboxId": waiting})
            assert row["state"] == "RUNNING" and row["currentNodeId"] == origin

        eventually(placed)
        print(
            f"cordon kept the running guest available, restored 32 MiB on {destination} "
            f"through {len(hashes)} peer chunks, then recovered the queued create on uncordon",
            flush=True,
        )
    finally:
        for node in cordoned:
            kubectl("uncordon", node)
        http("/v1/sandboxes/" + waiting, "DELETE", expect=[204, 404])
        api(sb, method="DELETE")
