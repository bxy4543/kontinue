# What to reuse across code repair candidates

[中文](README.zh.md) · [Group samples](samples.csv) · [Roadmap](../../docs/ROADMAP.md) · [Worker inventory](../../docs/OPERATIONS.md#inspect-worker-arena-usage)

**Start with a memory template for this fixture.** For four candidates, restoring a prebuilt process index and repeating the search took 277 ms at P50 to deliver all four gradeable artifacts. Rebuilding the index took 663 ms, transferring JSON context took 335 ms and a live fork took 454 ms. With more preparation and 16 candidates, JSON transfer gave the fastest delivery, while fork used slightly less worker CPU. The next useful fork trial needs a real task with expensive state that is hard to serialize.

## Workload

The guest introduces a rounding defect in the [P95 implementation](../reporting.py). It builds an in-memory AST index over four repository files, searches by symbol and content and reproduces the defect. Candidates cycle through four fixed patches. Each patch runs against 1, 2, 10, 20, 21 and 40 successful samples plus one failed sample. Only the first patch passes. An incorrect but verifiable answer counts as delivered. The heavier variant also localizes the error across 639 prefixes of [640 historical measurements](../kind-20261205-ms.json), of which 607 produce the wrong P95. The experiment uses no model and leaves checkout sources untouched.

- `fresh` starts each sandbox from the same base image, runs the server, builds the index, searches and tests. Kontinue still provides the Carrier Pod.
- `template` restores the indexed memory template for each candidate and repeats search and testing.
- `serialized` searches once in a parent restored from the template. Each candidate restores the same template and receives the JSON context over stdin.
- `fork` searches once in a parent restored from the template. A single fork request captures the parent and starts all children with its in-process context.

Each position writes its patch and results to the same path on an independent filesystem. After all writes, the client checks markers, positions, artifact contents and execution identities. It verifies the parent process and filesystem are unchanged. The two context-sharing modes inherit one marker, the other modes generate independent markers. No writable volume is shared. Delivery includes parent creation, capture, collection, persistence and parent verification. Template build, pool gating and cleanup are recorded separately.

## First study on 2026-12-16

Services used `82a5a9f` with the benchmark under development. The client ran Python 3.15.2 on Darwin arm64. Two Kind v1.37.0 workers shared one arm64 Linux VM with 12 vCPUs and 11.73 GiB RAM, runsc `release-20261116.0`, MinIO, PostgreSQL, Redis and a target of 20 generic Carrier Pods per worker. Each group runs its candidates concurrently. Groups run sequentially, rotating the mode order each round. With four groups per cell, nearest-rank P95 is the maximum. A pilot team's existing pipeline remains to be measured.

Values are group delivery P50 / P95 in milliseconds after pool refill and L1 prewarming on both workers. All template and JSON candidates restored from L1. All fork children restored from L2.

| Task | Width | Fresh | Template | JSON reuse | Fork |
|---|---:|---:|---:|---:|---:|
| Search | 1 | 398 / 410 | 152 / 158 | 250 / 290 | 366 / 435 |
| Search | 4 | 663 / 798 | 277 / 351 | 335 / 474 | 454 / 671 |
| Search | 16 | 1673 / 2363 | 488 / 718 | 608 / 690 | 794 / 896 |
| History | 1 | 377 / 459 | 210 / 289 | 387 / 428 | 457 / 527 |
| History | 4 | 864 / 931 | 442 / 493 | 509 / 549 | 513 / 738 |
| History | 16 | 2075 / 2204 | 843 / 899 | 755 / 890 | 971 / 1015 |

- **First use.** Template builds took 483 ms for search and 640 ms for history. The first single-candidate search from the template took another 109 ms, so a one-off run may favor a fresh process. Parallel stage durations overlap. The fork request includes `node_checkpoint_ms`, which includes `driver_checkpoint_ms`.
- **Resources.** In table order, history at width 16 delivered 6.95, 15.63, 16.19 and 13.72 gradeable candidates per second. Per thousand results, workers used 1076, 386, 277 and 264 CPU seconds and 346, 149, 140 and 171 GiB-seconds. Throughput uses total active group time including cleanup and excludes gaps. Combined worker cgroup CPU deltas and memory integrated by trapezoids at roughly 100 ms intervals include resident services, caches and background refill. They cannot isolate a guest.
- **Consecutive bursts.** Without refill waits the two width-16 template groups took 666 and 1246 ms, with 26/32 warm Carrier hits. The two fork groups took 1799 and 1853 ms with 17 warm hits and 10 L3 restores. Carrier allocation and snapshot tier are separate measurements.
- **Placement.** Without cross-node prewarming, template restores could still use the origin's L1 in both rounds. A separate drill temporarily cordoned the origin on the dedicated cluster. One L3 candidate took 366 ms, then groups of 4 and 16 restored from L2 in 284 and 684 ms. All 21 delivered and cleaned up. They are outside the matrix.
- **Integrity.** Across the four profiles in the CSV, all 992 positions in 128 groups were gradeable. 272 patches passed. There were zero execution failures, incomplete groups or pending sandbox deletions. A separate drill dropped the first successful fork reply. Repeating the same key preserved the capture and all four execution identities.
- **Disk.** An idle inventory including exploratory runs counted 827,285,504 allocated bytes and 8,540 inodes on the two workers. Captured chunks used 523,227,136 bytes. The estimate identified 59 downloaded files totaling 122,097,664 bytes. These totals cannot establish growth per candidate. During an active sandbox the inventory suppressed candidates, returned JSON over budget and left the guest responsive.

A separate storage comparison encountered VM contention before injecting any delay. A four-candidate fork took 19.5 seconds. We stopped after 12 of 16 groups with 96 results and no pending sandbox deletions, excluded from the matrix. With 25 ms egress delay on the MinIO Pod and the template origin cordoned, a separate L3 candidate delivered in 1814 ms and cleaned up. Scheduling and networking were restored. This establishes completion under delay only. The incremental latency remains unknown.

## Reproduce and audit

From the repository root, configure `KONTINUE_API_URL`, `KONTINUE_GATEWAY_URL`, `KONTINUE_TENANT_TOKEN` and the matching `BASE_IMAGE` for a dedicated deployment. Set `CLUSTER_NAME` to the same Kind cluster. The commands below require Docker access to worker cgroup v2 counters and kubectl access to pool state in Redis. Set `KONTINUE_TRACE_TOKEN` for checkpoint spans. Omit both `--kind` and `--wait-idle` for public API measurements only.

```bash
set -eu
out="$(mktemp -d)"
python3 benchmark/compare_branches.py --output "$out/warm" --kind "$CLUSTER_NAME" --wait-idle 20
python3 benchmark/compare_branches.py --output "$out/history" --kind "$CLUSTER_NAME" --wait-idle 20 --history
python3 benchmark/compare_branches.py --output "$out/continuous" --kind "$CLUSTER_NAME" --widths 4 16 --rounds 2
python3 benchmark/compare_branches.py --output "$out/unpinned" --kind "$CLUSTER_NAME" --widths 4 16 --rounds 2 --wait-idle 20 --unpinned
python3 benchmark/audit_branches.py "$out/warm" "$out/history" "$out/continuous" "$out/unpinned" > "$out/samples.csv"
KONTINUE_TEST_LIVE_BRANCHES=1 python3 -m unittest discover -s benchmark -p test_live_branches.py
```

Use a new output directory per run. Inspect `report.json` and each group's `intent.json`, `result.json` and per-position files. The offline audit needs the same fixture sources. It recomputes expected results, hashes and summaries and rejects missing, duplicate or incomplete groups. CSV `max_*` columns are per-stage maxima within a group. Blank cells indicate an unavailable or inapplicable measurement. Preserve failed or interrupted directories and check reserved identities and ownership for pending cleanup. Start a new timed run after interruption. For durable batch recovery see the [P0 runner](../../examples/trl_sql_agent/README.md#batch-execution-and-recovery).
