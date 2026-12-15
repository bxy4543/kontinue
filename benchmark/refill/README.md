# Carrier refill under foreground load

Use an isolated two-worker Kind deployment with the development manifests, the local tenant, a preloaded Python image, two idle targets of 20 and no other clients. Export its dedicated kubeconfig. This experiment temporarily holds the PostgreSQL refill election lock, drains both pools and creates real sandboxes.

```sh
python3 benchmark/handoff/refill.py --disposable-cluster "$CLUSTER_NAME" tmp/refill-waves
```

Each trial starts with both pools full. Ten waves of four normal creates consume all 40 idle slots while the lock prevents refill. Each wave executes a command and deletes the sandboxes. In the quiet arm the session keeps the lock through four forced cold creates. In the overlap arm it releases the lock and starts the four requests when the Kubernetes watch sees the first new Carrier. Every measured request uses a fresh tier so a default-tier spare cannot satisfy it. The arms run in counterbalanced order. The timer starts at the SDK create call and ends after the first echo. The output contains the API return time separately.

Use the [operator metrics](../../docs/OPERATIONS.md#carrier-capacity-and-latency) to check concurrency and the cost of restoring idle capacity. The [Chinese results](results.zh.md) include the normal mixed-pool workload, fixed-pool C16 and limitations. The original diagnostic runs used loopback NodePorts, a Pod watch and local trace correlation. The standalone reproducer uses cluster-scoped port forwards and records only client timings. Compare runs with the same transport.

## Results

On separate fresh two-worker Kind clusters sharing a 12-CPU, 11.7 GiB arm64 OrbStack VM, the per-node limits of two idle and one active spare starts reduced peak overlapping background calls from 28 to 4. With refill running, forced C4 first-command P95 fell from 1304 to 477 ms between `8142133` and `8695424`. All 32 forced requests per build succeeded. Each arm had only 16 samples, so P95 was the maximum. The baseline also had a slow request with refill paused.

Both builds completed 376/376 mixed requests in the fresh comparison. Mixed C4 P95 fell from 1273 to 352 ms. Full-pool C16 immediately after refill regressed from 153 to 249 ms, including one slow wave. In the historical idle control it went from 203 to 207 ms. The new defaults prioritize cold tails. Check refill duration and direct hits under sustained bursts before choosing limits for a deployment.

The [controlled samples](controlled.csv) identify the fresh comparison as `baseline2` and `fresh`. The [mixed samples](reference.csv) use `base2/base3` and `fresh2/fresh3`. Count wall time once per stage and case. The [full-pool samples](warm.csv) use `base` and `fresh`. The [standalone run](reproduction.jsonl) used port forwarding. All 10 API replay and isolation cases and 19 node recovery drills passed on the final build.
