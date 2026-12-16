# Train a SQL agent with Kontinue and TRL

English · [简体中文](README.zh.md)

How long did the fastest first command in wave 3 of the historical idle group take? The agent writes SQL, Kontinue runs it in a fresh sandbox, and the model reads the result and answers. Training runs outside the sandbox and updates a LoRA adapter.

The base model is [SmolLM2-135M-Instruct](https://huggingface.co/HuggingFaceTB/SmolLM2-135M-Instruct). Hugging Face TRL runs [SFTTrainer](https://huggingface.co/docs/trl/v1.8.0/en/sft_trainer) and [GRPOTrainer](https://huggingface.co/docs/trl/v1.8.0/en/grpo_trainer) in one process. Its custom `rollout_func` hook lets the policy interact with Kontinue between generations. The hook is experimental, so the example pins TRL as well as the model revision.

We also considered [verl](https://github.com/verl-project/verl) for distributed training, [Agent Lightning](https://github.com/microsoft/agent-lightning) for proxy-based tracing and Kubernetes Jobs, and [ART](https://github.com/OpenPipe/ART) for its client and GPU training service. TRL fit this example because a laptop can run the weight updates while an existing Kontinue cluster handles tool execution.

## A measured run

On December 16, 2026, the trainer ran on an Apple M6 with 24 GiB of memory using MPS. A two-worker arm64 Kind cluster hosted the sandboxes. The [run record](run.json) includes the model revision, dataset digest, both adapter hashes, one group of candidates and a held-out example.

**On the same 24 held-out questions, the base model answered 0 correctly, 24 SFT steps raised that to 8, and 96 GRPO steps left the score at 8.** The default run used 552 distinct sandboxes for 96 demonstrations, 384 online trajectories and 72 evaluation trajectories. Rewards varied within 12 of the 96 groups. Reloading the GRPO adapter reproduced the SQL, observation and answer for all 24 questions.

For the question above, the SFT model used `MAX` and reported 206.934 ms. After GRPO it generated `SELECT MIN(ms) FROM idle WHERE wave = 3;` and reported **154.041 ms**. It learned to use `MIN` for “fastest” in the idle group but also used it for “slowest”. It still picked the wrong table for the refill group. All 24 queries ran successfully, yet overall answer accuracy did not improve.

These questions share a fixed wording pattern, two tables and three aggregates. We inspected held-out results during development. The scores describe this exercise and do not establish general SQL proficiency.

## Batch execution and recovery

Configure the API, gateway and tenant token as described below. Use a guest image built with the current `ktd`. Older images can miss background command timeouts. Run from the repository root with Python 3.12 on a local POSIX filesystem. This path needs no model download or training packages.

```bash
export PYTHONPATH="$PWD/sdk/python"
python3 examples/trl_sql_agent/replay.py --check
python3 examples/trl_sql_agent/replay.py --output tmp/sql-batch --workers 4
python3 examples/trl_sql_agent/replay.py --output tmp/sql-batch --resume --max-attempts 3
```

`--check` checks API and gateway readiness and tenant read access. It allocates no sandboxes and cannot establish worker capacity. The first batch runs 24 held-out reference queries in independent sandboxes from one memory snapshot. Recovery skips completed positions, reconciles pending work and retries cleanup. Each position gets two attempts by default. Raising `--max-attempts` to 3 allows three attempts total across restarts. Unresolved work, failed commands or pending cleanup give a nonzero exit status.

To supply fixed candidates, add `--input candidates.jsonl` on the first run in a fresh directory. Each line contains an exact benchmark question and a SQL string. Duplicate rows have independent positions. The read-only tool receives model output only on stdin.

```json
{"question":"For wave 3 after a quiet period, report the fastest first-command latency.","sql":"SELECT MIN(ms) FROM idle WHERE wave = 3;"}
```

- `inputs.json` records ordered inputs, a digest of the tool and dataset, and the snapshot ID. The authoritative ledger, `batch.sqlite3`, records intent before creation and commits each result before sandbox deletion. Keep the entire directory, the original snapshot and access to the same tenant. Only one writer can use a directory at a time.
- On normal exit, `results.jsonl` contains the latest record for each started position in input order. `attempts.jsonl` contains all attempts. After a hard kill, use `--resume` to rebuild missing or stale exports. Inspect `status`, `failed_step`, `error`, `exit_code` and `cleanup_pending`. Grade only `succeeded` results. Both `invalid` and `empty` are valid tool observations. Wall time in `elapsed_ms` includes interruptions.
- The [runner](batch.py) reuses the creation key and checks the original execution and PID or unique command marker. An unconfirmed launch is `unknown`. A command may already have had side effects. Only tasks marked `retry_safe=True`, including these read-only queries, permit another dispatch. Cleanup retries separately and stops on ownership changes.
- A generic `Candidate` can request `artifacts=("/tmp/answer.txt",)`. Up to 16 files totaling 1 MiB are stored by path with Base64 data and SHA-256. Stdout is limited to 64 KiB. Collect only trusted outputs. Keep secrets out of task labels, SQL, outputs and files. The independent snapshot survives deletion of the builder template. Isolate directories by tenant and retire snapshots and local data under your retention policy once no batch needs them for recovery.

The trainer saves each tool batch before generating answers. Use `--resume` on the directory in the error message, for example `--output tmp/trl-run/batches/0000-base`. Recovery covers tool execution only. Model sampling, optimizer state, rewards and training progress are outside this boundary.

## Run locally

Start at the repository root with Python 3.12, a reachable Kontinue API and Gateway, and a tenant token that can create templates and sandboxes. Follow the [local Kind instructions](../../README.md#local-kind-cluster) to set `KONTINUE_API_URL`, `KONTINUE_GATEWAY_URL` and `KONTINUE_TENANT_TOKEN`, or use your existing deployment. The default image is the Kind deployment's `ghcr.io/lingdie/kontinue/python-agent:dev`. A custom `BASE_IMAGE` must provide ktd, curl and Python 3 with SQLite support.

```bash
python3.12 -m venv tmp/trl-env
. tmp/trl-env/bin/activate
python -m pip install -r examples/trl_sql_agent/requirements.txt
export PYTHONPATH="$PWD/sdk/python"
python examples/trl_sql_agent/train.py --output tmp/trl-run
```

The first run downloads the public model. Use a single process and a new output directory. The trainer selects CUDA, Apple MPS or CPU in that order. No external model API or sandbox GPU is required. The example uses up to four sandboxes concurrently.

- `summary.json` counts questions that returned a number, returned the right number and also produced a correct final answer at each evaluation. It also counts GRPO groups with varying rewards.
- `trajectories.jsonl` records the question, generated or demonstrated SQL, sandbox ID, observation, answer and reward. The phases are `base`, `demo`, `sft`, `grpo` and `final`.
- `sft/` and `grpo/` hold the two LoRA adapters. Reload one and repeat the held-out evaluation in new sandboxes with this command.

```bash
python examples/trl_sql_agent/train.py --evaluate tmp/trl-run/grpo --output tmp/trl-replay
```

## Training and grading

1. [The workload](environment.py) uses 640 [first-command measurements](../../benchmark/kind-20261205-ms.json) from two archived groups, `now` at refill and `idle` after inactivity. Both contain 20 waves at concurrency 16. Training queries the saved samples directly. Each wave yields three questions about the minimum, maximum and mean. Waves 3, 7, 12 and 18 are held out in both runs, leaving 96 training and 24 evaluation questions. Rules generate the questions and demonstration SQL.
2. [The tool server](sql_tool.py) loads separate read-only, in-memory SQLite databases for training and evaluation. Kontinue captures a memory template after the server is ready. Each call restores a fresh sandbox and passes the model output to a fixed curl command on stdin. Only single-table, single-wave aggregates that match the allowed SQL grammar reach SQLite. The caller controls the database selection.
3. [Supervised fine-tuning](train.py) starts by executing 96 reference queries in sandboxes and independently checking the results in Python. Each trace gives two completion-only training examples, one for the SQL and one for reporting the result. A demonstration names either the table or the statistic directly.
4. During online training, the model must infer both the table from the timing description and the aggregate from the wording. Each step samples four trajectories for one training question. TRL updates the policy using relative rewards within the group. The `env_mask` excludes tool feedback from the loss. Base, SFT and GRPO evaluations use the same held-out questions and greedy decoding.
5. Invalid or empty queries earn 0, a wrong number earns 0.25, a correct number with a wrong final answer earns 0.75, and a correct result and answer earn 1. The trainer computes the reference value from the raw samples, allowing for the tool's rounding to three decimals. If results are missing or cleanup remains pending after retries, training stops before grading the group and retains its tool records.

Run `PYTHONPATH=sdk/python python3 -m unittest discover -s examples/trl_sql_agent` to check data separation, SQL restrictions, grading, retries, recovery and cleanup offline. The live test is opt-in. Use a dedicated cluster for the following drill. It kills the local runner, resumes twice and checks lost responses, file collection, real timeouts and deletion.

```bash
KONTINUE_TEST_LIVE_BATCH=1 PYTHONPATH=sdk/python python3 -m unittest discover -s examples/trl_sql_agent -p test_live.py
```
