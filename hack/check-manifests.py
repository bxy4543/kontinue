"""Check development manifests, workflows and the rendered production chart."""

import subprocess
import tempfile
from pathlib import Path

import yaml


class UniqueKeys(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep)
        if len(result) != len(node.value):
            raise ValueError(f"duplicate YAML key near {node.start_mark}")
        return result


def check_resources(source):
    for obj in yaml.load_all(source, Loader=UniqueKeys):
        if obj is None:
            continue
        if not (obj["apiVersion"] and obj["kind"] and obj["metadata"]["name"]):
            raise ValueError("missing resource identity")


def main():
    for path in Path("deploy").glob("*.yaml"):
        with path.open() as stream:
            check_resources(stream)
    for path in Path(".github/workflows").glob("*.y*ml"):
        with path.open() as stream:
            yaml.load(stream, Loader=UniqueKeys)
    values = {
        "images": {
            name: f"example.org/{name}@sha256:{'a' * 64}"
            for name in ("apiserver", "gateway", "worker", "carrier")
        },
        "postgres": {"host": "postgres.example.org"},
        "redis": {"url": "rediss://redis.example.org"},
        "s3": {"url": "https://storage.example.org/bucket", "region": "us-east-1"},
        "worker": {"volumeStoreID": "test-store"},
    }
    with tempfile.NamedTemporaryFile(mode="w") as fixture:
        yaml.safe_dump(values, fixture)
        fixture.flush()
        args = ["deploy/production", "-f", fixture.name]
        subprocess.run(["helm", "lint", "--strict", *args], check=True)
        rendered = subprocess.check_output(["helm", "template", "verify", *args])
        check_resources(rendered)
        for key, flag, value in (
            ("arenaMaxBytes", "arena-max-bytes", 10737418240),
            ("arenaMaxInodes", "arena-max-inodes", 100000),
        ):
            if rendered.count(f"--{flag}=0".encode()) != 1:
                raise ValueError(f"missing worker default for {flag}")
            command = ["helm", "template", "verify", *args, "--set"]
            custom = subprocess.check_output([*command, f"worker.{key}={value}"])
            if custom.count(f"--{flag}={value}".encode()) != 1:
                raise ValueError(f"incorrect worker value for {flag}")
            invalid = subprocess.run([*command, f"worker.{key}=-1"], capture_output=True)
            if invalid.returncode == 0 or key.encode() not in invalid.stderr:
                raise ValueError(f"expected rejection for negative worker.{key}")


if __name__ == "__main__":
    main()
