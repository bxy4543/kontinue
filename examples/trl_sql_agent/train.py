"""Train and evaluate a two-turn latency analyst using TRL and Kontinue."""

import argparse
import hashlib
import json
import shlex
from pathlib import Path
from typing import Any

import torch
from datasets import Dataset
from environment import DATA, HELD_OUT, Environment, Task, environment, workload
from peft import LoraConfig, PeftModel, get_peft_model
from replay import query, run_queries
from transformers import AutoModelForCausalLM, AutoTokenizer, PreTrainedTokenizerBase, set_seed
from trl import GRPOConfig, GRPOTrainer, SFTConfig, SFTTrainer

MODEL = "HuggingFaceTB/SmolLM2-135M-Instruct"
REVISION = "12fd25f77366fa6b3b4b768ec3050bf629380bac"
SEED = 42
GROUP = 4
SYSTEM = (
    "You query SQLite tables now(wave, ms) and idle(wave, ms). "
    "Use now right after refill and idle after a quiet period. "
    "Write only one SELECT using MIN, MAX or AVG and WHERE wave = N. "
    "After the tool replies, return only the number with three decimal places."
)


def prompt(question: str) -> str:
    return (
        f"<|im_start|>system\n{SYSTEM}<|im_end|>\n"
        f"<|im_start|>user\n{question}<|im_end|>\n<|im_start|>assistant\n"
    )


def feedback(observation: str) -> str:
    return f"\n<|im_start|>tool\n{observation}<|im_end|>\n<|im_start|>assistant\n"


@torch.no_grad()
def generate(
    model: PeftModel,
    tokenizer: PreTrainedTokenizerBase,
    contexts: list[list[int]],
    limit: int,
    sample: bool,
) -> list[list[int]]:
    inputs = tokenizer.pad(
        [{"input_ids": ids} for ids in contexts],
        padding=True,
        padding_side="left",
        return_tensors="pt",
    ).to(model.device)
    output = model.generate(
        **inputs,
        do_sample=sample,
        max_new_tokens=limit,
        top_k=0 if sample else None,
        pad_token_id=tokenizer.pad_token_id,
    )
    tokens = output[:, inputs.input_ids.shape[1] :].tolist()
    eos = tokenizer.eos_token_id
    return [row[: row.index(eos) + 1] if eos in row else row for row in tokens]


class Agent:
    def __init__(
        self, env: Environment, tokenizer: PreTrainedTokenizerBase, tasks: list[Task], output: Path
    ) -> None:
        self.env = env
        self.tokenizer = tokenizer
        self.train = {prompt(t.question): t for t in tasks if t.split == "train"}
        self.test = [t for t in tasks if t.split == "eval"]
        self.output = output
        self.mixed_groups = 0
        self.batch_number = 0

    def execute(self, tasks: list[Task], sql: list[str], phase: str) -> list[tuple[str, str]]:
        directory = self.output / "batches" / f"{self.batch_number:04d}-{phase}"
        self.batch_number += 1
        rows = run_queries(
            self.env.client,
            directory,
            [query(task, statement) for task, statement in zip(tasks, sql, strict=True)],
            snapshot_id=self.env.snapshot_id,
            workers=GROUP,
        )
        # A partial group has no valid training reward. Its successful tool
        # observations and pending cleanup remain independently recoverable.
        results = []
        for row in rows:
            if row.status != "succeeded" or row.stdout is None or row.cleanup_pending:
                limit = max(item.attempt for item in rows) + 1
                raise RuntimeError(
                    "Incomplete tool batch. Check results.jsonl and resume with "
                    f"python examples/trl_sql_agent/replay.py --output {shlex.quote(str(directory))} "
                    f"--resume --max-attempts {limit}"
                )
            results.append((row.sandbox_id, row.stdout))
        return results

    def record(
        self, phase: str, task: Task, sandbox: str, sql: str, observation: str, answer: str
    ) -> float:
        reward = task.score(observation, answer)
        question = task.demo_question if phase == "demo" else task.question
        row = dict(
            phase=phase,
            question=question,
            sandbox=sandbox,
            sql=sql,
            observation=observation,
            answer=answer,
            reward=reward,
        )
        with (self.output / "trajectories.jsonl").open("a") as file:
            print(json.dumps(row), file=file)
        return reward

    def demonstrations(self) -> Dataset:
        rows = []
        tasks = list(self.train.values())
        results = self.execute(tasks, [t.demonstration for t in tasks], "demo")
        for task, (box, result) in zip(tasks, results, strict=True):
            text = prompt(task.demo_question)
            sql = task.demonstration
            if self.record("demo", task, box, sql, result, result) != 1:
                raise RuntimeError(f"SQLite and Python disagree for {task.question}")
            rows.append({"prompt": text, "completion": sql})
            rows.append(
                {
                    "prompt": text + sql + self.tokenizer.eos_token + feedback(result),
                    "completion": result,
                }
            )
        return Dataset.from_list(rows)

    def run_batch(self, model: PeftModel, tasks: list[Task], phase: str) -> dict[str, Any]:
        tokenizer = self.tokenizer
        sample = phase == "grpo"
        prompts = [tokenizer.encode(prompt(t.question), add_special_tokens=False) for t in tasks]
        actions = generate(model, tokenizer, prompts, 24, sample)
        sql = tokenizer.batch_decode(actions, skip_special_tokens=True)
        results = self.execute(tasks, sql, phase)
        # Retain the original sampled token IDs. Only model tokens contribute to
        # GRPO loss. The SQLite observation and message separators are external.
        replies = [
            tokenizer.encode(feedback(value), add_special_tokens=False) for _, value in results
        ]
        contexts = [p + a + r for p, a, r in zip(prompts, actions, replies, strict=True)]
        answers = generate(model, tokenizer, contexts, 12, sample)
        decoded = tokenizer.batch_decode(answers, skip_special_tokens=True)
        scores = [
            self.record(phase, t, box, query, value, answer)
            for t, (box, value), query, answer in zip(tasks, results, sql, decoded, strict=True)
        ]
        turns = list(zip(actions, replies, answers, strict=True))
        return {
            "prompt_ids": prompts,
            "completion_ids": [a + r + b for a, r, b in turns],
            "env_mask": [[1] * len(a) + [0] * len(r) + [1] * len(b) for a, r, b in turns],
            "logprobs": None,  # On-policy, one update per batch, no vLLM correction.
            "scores": scores,
        }

    def rollout(self, prompts: list[str], trainer: GRPOTrainer) -> dict[str, Any]:
        if len(prompts) != GROUP or len(set(prompts)) != 1:
            raise RuntimeError("Run this example in one process with one question per group")
        model = trainer.accelerator.unwrap_model(trainer.model)
        batch = self.run_batch(model, [self.train[p] for p in prompts], "grpo")
        self.mixed_groups += int(len(set(batch["scores"])) > 1)
        return batch

    def evaluate(self, model: PeftModel, phase: str) -> dict[str, int]:
        model.eval()
        scores = []
        for start in range(0, len(self.test), GROUP):
            batch = self.test[start : start + GROUP]
            scores.extend(self.run_batch(model, batch, phase)["scores"])
        summary = {
            "tasks": len(scores),
            "executed": sum(score > 0 for score in scores),
            "correct_query": sum(score >= 0.75 for score in scores),
            "correct_answer": scores.count(1.0),
        }
        print(phase, summary, flush=True)
        return summary


def execution_reward(scores: list[float], **kwargs: Any) -> list[float]:
    return scores


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--sft-steps", type=int, default=24)
    parser.add_argument("--grpo-steps", type=int, default=96)
    parser.add_argument("--evaluate", type=Path, help="Evaluate a saved adapter without training")
    args = parser.parse_args()
    if min(args.sft_steps, args.grpo_steps) < 1:
        parser.error("Training steps must be positive")
    args.output.mkdir(parents=True, exist_ok=False)
    set_seed(SEED)
    device = (
        "cuda"
        if torch.cuda.is_available()
        else "mps"
        if torch.backends.mps.is_available()
        else "cpu"
    )
    tokenizer = AutoTokenizer.from_pretrained(MODEL, revision=REVISION)
    base = AutoModelForCausalLM.from_pretrained(MODEL, revision=REVISION, dtype=torch.float32).to(
        device
    )
    tasks, stores = workload()
    summary = {
        "model": MODEL,
        "revision": REVISION,
        "seed": SEED,
        "device": device,
        "data_sha256": hashlib.sha256(DATA.read_bytes()).hexdigest(),
        "held_out_waves": sorted(HELD_OUT),
    }
    with environment(stores) as env:
        agent = Agent(env, tokenizer, tasks, args.output)
        if args.evaluate:
            model = PeftModel.from_pretrained(base, args.evaluate)
            summary["adapter"] = agent.evaluate(model, "adapter")
        else:
            model = get_peft_model(
                base,
                LoraConfig(
                    task_type="CAUSAL_LM",
                    r=16,
                    lora_alpha=32,
                    target_modules="all-linear",
                ),
            )
            model.print_trainable_parameters()
            summary["base"] = agent.evaluate(model, "base")
            common = dict(
                seed=SEED,
                report_to="none",
                save_strategy="no",
                bf16=False,
                gradient_checkpointing=False,
                disable_tqdm=True,
                logging_steps=4,
                dataloader_pin_memory=False,
                optim="adamw_torch",
            )
            sft = SFTTrainer(
                model=model,
                processing_class=tokenizer,
                train_dataset=agent.demonstrations(),
                args=SFTConfig(
                    output_dir=str(args.output / "sft"),
                    max_steps=args.sft_steps,
                    max_length=160,
                    per_device_train_batch_size=8,
                    learning_rate=8e-4,
                    warmup_steps=4,
                    completion_only_loss=True,
                    **common,
                ),
            )
            sft_result = sft.train()
            model.save_pretrained(args.output / "sft")
            summary["sft"] = agent.evaluate(model, "sft")
            del sft
            trainer = GRPOTrainer(
                model=model,
                processing_class=tokenizer,
                rollout_func=agent.rollout,
                train_dataset=Dataset.from_dict({"prompt": list(agent.train)}),
                reward_funcs=execution_reward,
                args=GRPOConfig(
                    output_dir=str(args.output / "grpo"),
                    max_steps=args.grpo_steps,
                    num_generations=GROUP,
                    per_device_train_batch_size=GROUP,
                    max_completion_length=64,
                    temperature=1.0,
                    learning_rate=5e-5,
                    loss_type="grpo",
                    **common,
                ),
            )
            trainer.train()
            model.save_pretrained(args.output / "grpo")
            summary["grpo"] = agent.evaluate(model, "final")
            summary.update(
                demonstrations=len(agent.train),
                sft_loss=sft_result.training_loss,
                sft_steps=args.sft_steps,
                grpo_steps=args.grpo_steps,
                rollouts=args.grpo_steps * GROUP,
                group_size=GROUP,
                groups_with_reward_variation=agent.mixed_groups,
            )
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
