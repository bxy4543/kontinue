"""Compare forced C4 starts with and without a concurrent refill on disposable Kind."""

import argparse
import base64
import contextlib
import json
import secrets
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from warm import bench, forward


def leader_key():
    # Match store.advisoryKey so the session holds only the refill election.
    value = 14695981039346656037
    for byte in b"kontinue.replenisher":
        value = ((value ^ byte) * 1099511628211) % (1 << 64)
    return value % (1 << 63)


def lock_sql(proc, action):
    proc.stdin.write(f"SELECT pg_advisory_{action}({leader_key()}); SELECT 'done';\n")
    proc.stdin.flush()
    for line in proc.stdout:
        if line.strip() == "done":
            return
    raise RuntimeError("refill lock session closed")


@contextlib.contextmanager
def paused(k):
    cmd = [
        *k,
        "exec",
        "-i",
        "deploy/kontinue-postgres",
        "--",
        "psql",
        "-XAtq",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "kontinue",
        "-d",
        "kontinue",
    ]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
        try:
            lock_sql(proc, "lock")
            yield proc
        finally:
            # Closing stdin ends the PostgreSQL session even on a failed wave.
            proc.stdin.close()
            proc.wait(timeout=15)


def release_on_watch(context, proc):
    k = ["kubectl", "--context", context, "-n", "kontinue-sandboxes"]
    collection = "/api/v1/namespaces/kontinue-sandboxes/pods"
    version = json.loads(subprocess.check_output([*k, "get", "--raw", collection]))["metadata"][
        "resourceVersion"
    ]
    # Watch from the list version so the first added Pod cannot fall between
    # releasing the lock and establishing the watch.
    path = f"{collection}?watch=1&timeoutSeconds=20&resourceVersion={version}&labelSelector=kontinue.sh%2Frole%3Dcarrier-pod"
    with subprocess.Popen([*k, "get", "--raw", path], stdout=subprocess.PIPE) as watch:
        try:
            lock_sql(proc, "unlock")
            for line in watch.stdout:
                if json.loads(line)["type"] == "ADDED":
                    return
            raise RuntimeError("no spare Pod observed after releasing refill lock")
        finally:
            watch.terminate()


def idle(k, cluster):
    keys = [f"kt:pool:idle:{cluster}-worker{suffix}:default" for suffix in ("", "2")]
    script = "return {redis.call('SCARD',KEYS[1]),redis.call('SCARD',KEYS[2])}"
    return list(
        map(
            int,
            subprocess.check_output(
                [
                    *k,
                    "exec",
                    "deploy/kontinue-redis",
                    "--",
                    "redis-cli",
                    "--raw",
                    "EVAL_RO",
                    script,
                    "2",
                    *keys,
                ]
            ).split(),
        )
    )


def wave(work, cold):
    try:
        with ThreadPoolExecutor(4) as pool:
            return list(pool.map(lambda _: work.startup(cold=cold), range(4)))
    finally:
        work.cleanup()


def run(args, stack):
    context = "kind-" + args.disposable_cluster
    k = ["kubectl", "--context", context, "-n", "kontinue-system"]
    args.out.mkdir(parents=True, exist_ok=False)
    out = stack.enter_context((args.out / "waves.jsonl").open("x"))
    secret = json.loads(
        subprocess.check_output([*k, "get", "secret", "kontinue-api-credentials", "-o", "json"])
    )["data"]
    client = bench.Client(
        base_url=forward(stack, k, "kontinue-apiserver", 8081, args.out),
        gateway_url=forward(stack, k, "kontinue-gateway", 8080, args.out),
        tenant_token=json.loads(base64.b64decode(secret["tenants.json"]))["local"][0],
        retries=0,
        timeout=120,
    )
    tpl = "refill-" + secrets.token_hex(5)
    info = client.create_template(
        template_id=tpl,
        name=tpl,
        base_image=bench.IMAGE,
        warmup_script="echo ready",
        pin_in_l1_tmpfs=True,
    )
    stack.callback(client.delete_template, tpl)
    if info["phase"] != "Ready":
        raise RuntimeError("template is not ready")
    work = bench.Workload(client, tpl, tpl)
    for i, overlap in enumerate([True, False, False, True, False, True, True, False]):
        deadline = time.monotonic() + 120
        while idle(k, args.disposable_cluster) != [20, 20]:
            if time.monotonic() >= deadline:
                raise RuntimeError("requires exactly 20 idle slots on each of two workers")
            time.sleep(0.5)
        with paused(k) as proc:
            for _ in range(10):
                wave(work, False)
            if idle(k, args.disposable_cluster) != [0, 0]:
                raise RuntimeError("pool did not drain")
            time.sleep(1)
            if overlap:
                release_on_watch(context, proc)
            else:
                time.sleep(2)
            rows = wave(work, True)
            print(
                json.dumps(dict(round=i + 1, overlap=overlap, samples=rows)), file=out, flush=True
            )
    if work.audit():
        raise RuntimeError("sandbox cleanup incomplete")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--disposable-cluster",
        required=True,
        help="Kind name. This test drains the pool and pauses refill.",
    )
    parser.add_argument("out", type=Path)
    with contextlib.ExitStack() as stack:
        run(parser.parse_args(), stack)
