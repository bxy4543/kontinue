import re
import secrets
from contextlib import ExitStack

from . import cluster
from .cluster import (
    api,
    daemon,
    eventually,
    execute,
    http,
    kubectl,
    node_exec,
    owner,
    prove_adoption,
    read_marker,
    restart,
    sql,
    start_marker,
)


def golden_pin(tpl):
    snapshot = tpl["goldenSnapshotId"].replace("'", "''")
    digest = sql(f"SELECT manifest_digest FROM kt_snapshots WHERE snapshot_id='{snapshot}'")
    assert re.fullmatch("[0-9a-f]{64}", digest), "missing catalog digest for golden pin"
    return "/run/kontinue-arena/l1-tmpfs/" + digest


def pin_pressure():
    root = "/run/kontinue-arena/l1-tmpfs"
    worker, *peers = sorted(cluster.nodes - {cluster.control})
    with ExitStack() as stack:
        for peer in peers:
            if kubectl("get", "node", peer, "-o", "jsonpath={.spec.unschedulable}") != "true":
                kubectl("cordon", peer)
                stack.callback(kubectl, "uncordon", peer)

        def template():
            _, tpl = http(
                "/v1/templates",
                "POST",
                {
                    "name": "pin-pressure-" + secrets.token_hex(4),
                    "baseImage": cluster.args.base_image,
                    "pinInL1Tmpfs": True,
                },
            )
            stack.callback(http, "/v1/templates/" + tpl["templateId"], "DELETE")
            pin = golden_pin(tpl)
            node_exec(worker, "test", "-d", pin)
            return tpl, pin

        def clone(tpl):
            _, sb = http(
                "/v1/sandboxes",
                "POST",
                {"templateId": tpl["templateId"], "idleTimeoutSeconds": 86400},
            )
            stack.callback(api, sb, method="DELETE")
            return sb

        tpl_a, pin_a = template()
        active = clone(tpl_a)
        assert active["arenaTier"] == "L1_TMPFS" and active["restoreViewCopiedBytes"] == 0
        marker = start_marker(active)
        node, rec = owner(active)
        assert node == worker
        tpl_b, pin_b = template()
        restart(node)
        prove_adoption(active, marker, node, rec)
        # Put the active pin first, then the idle pin, irrespective of prior drills.
        entries = node_exec(
            node,
            "find",
            root,
            "-mindepth",
            "1",
            "-maxdepth",
            "1",
            "-type",
            "d",
            "-printf",
            "%T@ %f\n",
        ).splitlines()
        oldest = min(
            int(float(stamp))
            for stamp, name in (line.split(" ", 1) for line in entries)
            if re.fullmatch("[0-9a-f]{64}", name)
        )
        node_exec(node, "touch", "-d", f"@{oldest - 2}", pin_a)
        node_exec(node, "touch", "-d", f"@{oldest - 1}", pin_b)
        assert node_exec(node, "findmnt", "-n", "-T", root, "-o", "TARGET,FSTYPE").split() == [
            root,
            "tmpfs",
        ]
        blocks, free, block = map(
            int, node_exec(node, "stat", "-f", "-c", "%b %f %S", root).split()
        )
        limit = (blocks - free + 1) * block
        original = blocks * block
        assert 0 < limit < original

        # Limit this test mount without allocating filler pages on the host.
        def resize(size):
            node_exec(node, "mount", "-o", f"remount,size={size}", root)

        resize(limit)
        try:
            tpl_c, pin_c = template()
            node_exec(node, "test", "!", "-e", pin_b)
            a_inode = node_exec(node, "stat", "-c", "%d:%i", pin_a + "/pages.img")
            assert a_inode == node_exec(node, "stat", "-c", "%d:%i", rec["viewPath"] + "/pages.img")
            assert read_marker(active) == marker
        finally:
            resize(original)
        recovered = clone(tpl_b)
        assert recovered["arenaTier"] == "L2_NVME" and recovered["restoreViewCopiedBytes"] > 0
        assert execute(recovered, "print(6 * 7)") == "42"
        # Damage only this drill's idle pin. Keep its length and verify the
        # resulting L2 view against the original before executing guest code.
        pages = pin_c + "/pages.img"
        size, links = map(int, node_exec(node, "stat", "-c", "%s %h", pages).split())
        assert size > 0 and links == 1
        digest = node_exec(node, "sha256sum", pages).split()[0]
        original_byte = int(node_exec(node, "od", "-An", "-tu1", "-N1", pages))

        def write_byte(value):
            node_exec(
                node,
                "sh",
                "-ec",
                'printf "%b" "$1" | dd of="$2" bs=1 count=1 conv=notrunc status=none',
                "sh",
                f"\\0{value:03o}",
                pages,
            )

        write_byte(original_byte ^ 1)
        try:
            assert int(node_exec(node, "stat", "-c", "%s", pages)) == size
            assert node_exec(node, "sha256sum", pages).split()[0] != digest
            checked = clone(tpl_c)
            assert checked["arenaTier"] == "L2_NVME" and checked["restoreViewCopiedBytes"] > 0
            _, checked_owner = owner(checked)
            assert (
                node_exec(node, "sha256sum", checked_owner["viewPath"] + "/pages.img").split()[0]
                == digest
            )
            assert execute(checked, "print(14 * 3)") == "42"
        finally:
            write_byte(original_byte)
        print(
            f"same-size damage to a {size}-byte L1 page image fell back to a verified L2 view",
            flush=True,
        )
        print(
            f"{node} tmpfs limit {limit} bytes, active pages inode {a_inode}, new pin {pin_c}, "
            f"evicted clone restored through L2 with {recovered['restoreViewCopiedBytes']} copied bytes",
            flush=True,
        )


def template_start_failure():
    template_id = "drill-start-" + secrets.token_hex(6)
    path = "/v1/templates/" + template_id
    workers = cluster.nodes - {cluster.control}
    before = {node: daemon(node)[0] for node in workers}
    # Keep the failed image request on the worker's own loopback interface.
    http(
        "/v1/templates",
        "POST",
        {
            "templateId": template_id,
            "name": template_id,
            "baseImage": "127.0.0.1:1/missing:" + template_id,
        },
        expect=[500, 503],
    )
    try:

        def released():
            tpl = http(path)[1]
            assert tpl["phase"] == "Failed" and not tpl.get("goldenSnapshotId")
            logs = http(path + "/logs")[1]["logs"]
            assert (
                logs.count("template builder activation failed")
                == logs.count("carrier released")
                == 1
            )
            assert (
                sql(f"SELECT build IS NULL FROM kt_templates WHERE template_id='{template_id}'")
                == "t"
            )
            for node in workers:
                rows = node_exec(
                    node,
                    "sh",
                    "-ec",
                    """find /var/lib/kontinue-arena/cas/scratch/ownership -maxdepth 1 -name '*.json' -exec jq -r '.sandboxId' {} +""",
                )
                assert "builder-" + template_id not in rows.splitlines()

        eventually(released)
        assert all(daemon(node)[0] == before[node] for node in workers)
        _, tpl = http(path + "/builds", "POST", {"baseImage": cluster.args.base_image})
        assert tpl["phase"] == "Ready" and tpl["version"] == 2 and tpl["goldenSnapshotId"]
        _, sb = http("/v1/sandboxes", "POST", {"templateId": template_id})
        try:
            assert execute(sb, "print(21 * 2)") == "42"
        finally:
            api(sb, method="DELETE")
        print(
            "failed image activation released its Carrier on the same daemon; "
            "version 2 captured a golden snapshot and served a guest",
            flush=True,
        )
    finally:
        http(path, "DELETE")


def views():
    _, tpl = http(
        "/v1/templates",
        "POST",
        {"name": "restart-l1", "baseImage": cluster.args.base_image, "pinInL1Tmpfs": True},
    )
    try:
        verify_pinned_clone(tpl)
    finally:
        http("/v1/templates/" + tpl["templateId"], "DELETE")


def verify_pinned_clone(tpl):
    _, sb = http(
        "/v1/sandboxes", "POST", {"templateId": tpl["templateId"], "idleTimeoutSeconds": 86400}
    )
    try:
        assert sb["arenaTier"] == "L1_TMPFS" and sb["restoreViewCopiedBytes"] == 0
        marker = start_marker(sb)
        node, rec = owner(sb)
        assert node_exec(node, "findmnt", "-n", "-T", rec["viewPath"], "-o", "FSTYPE") == "tmpfs"
        pin = golden_pin(tpl)
        files = ("checkpoint.img", "pages_meta.img", "pages.img")
        identities = {}
        for filename in files:
            identity = node_exec(node, "stat", "-c", "%d:%i", pin + "/" + filename)
            assert (
                node_exec(node, "stat", "-c", "%d:%i", rec["viewPath"] + "/" + filename) == identity
            )
            identities[filename] = identity
        restart(node)
        prove_adoption(sb, marker, node, rec)
    finally:
        api(sb, method="DELETE")
    node_exec(node, "test", "!", "-e", rec["viewPath"])
    for filename in files:
        assert node_exec(node, "stat", "-c", "%d:%i", pin + "/" + filename) == identities[filename]
    print(
        f"L1 zero copied bytes, identical pin/view device and inodes {identities}; pin survived clone release",
        flush=True,
    )
