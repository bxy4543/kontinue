# 用 Kontinue 和 TRL 训练一个 SQL Agent

[English](README.md) · 简体中文

这个 Agent 回答的是 Kontinue 自己的性能问题。例如，在历史空闲组的第 3 批请求中，最快的一次首命令用了多少毫秒？模型先写 SQL，Kontinue 在一个新沙箱里执行查询，模型读到结果后再作答。训练器在沙箱外更新 LoRA 权重。

底层模型是 [SmolLM2-135M-Instruct](https://huggingface.co/HuggingFaceTB/SmolLM2-135M-Instruct)。选择 Hugging Face TRL 是因为同一进程就能运行 [SFTTrainer](https://huggingface.co/docs/trl/v1.8.0/en/sft_trainer) 和 [GRPOTrainer](https://huggingface.co/docs/trl/v1.8.0/en/grpo_trainer)，并通过自定义 `rollout_func` 把 Kontinue 接入采样过程。该接口仍在实验阶段，示例固定了 TRL 和模型版本。

选型时也看了 [verl](https://github.com/verl-project/verl) 的分布式训练、[Agent Lightning](https://github.com/microsoft/agent-lightning) 的代理采集和 Kubernetes Job 执行方式，以及 [ART](https://github.com/OpenPipe/ART) 的客户端和 GPU 训练服务。本例希望在笔记本上直接更新权重，只把工具执行交给现有的 Kontinue 集群，所以采用了 TRL。

## 一次实际训练

2026 年 12 月 16 日，训练器在 Apple M6（24 GiB，MPS）上运行，沙箱来自双工作节点的 arm64 Kind 集群。[运行记录](run.json)包含模型版本、数据摘要、两份权重的 SHA-256、同组候选和留出题的实际输出。

**同一组 24 道留出题，基础模型答对 0 道，24 步 SFT 后答对 8 道，再做 96 步 GRPO 后仍答对 8 道。** 训练和三次评测共用 552 个不同的沙箱，包含 96 条示范、384 条在线轨迹和 72 条评测轨迹。96 个采样组中，12 组的候选得分有差异。重新加载 GRPO 权重后，24 道题的 SQL、工具结果和回答都与保存前一致。

上面那道题在 SFT 后用了 `MAX`，得到 206.934 ms。GRPO 后的模型生成 `SELECT MIN(ms) FROM idle WHERE wave = 3;`，返回 **154.041 ms**。它改对了空闲组的“最快”问题，却把同组的“最慢”也改成了 `MIN`，而且仍然选错了补齐即发组的表。全部 24 条 SQL 都能执行，最终准确率却没有提高。

这些题共享固定句式、两张表和三种聚合操作。开发时查看过留出题结果，分数只反映本例的表现，不能据此估计通用 SQL 能力。

## 在本地运行

从仓库根目录运行。需要 Python 3.12、可用的 Kontinue API 和 Gateway，以及能创建模板和沙箱的租户令牌。按[本地 Kind 指南](../../README.zh.md#本地-kind-集群)设置 `KONTINUE_API_URL`、`KONTINUE_GATEWAY_URL` 和 `KONTINUE_TENANT_TOKEN`。已有集群可以直接用现有配置。默认镜像是 Kind 部署中的 `ghcr.io/lingdie/kontinue/python-agent:dev`。自定义 `BASE_IMAGE` 需要包含 ktd、curl 和支持 SQLite 的 Python 3。

```bash
python3.12 -m venv tmp/trl-env
. tmp/trl-env/bin/activate
python -m pip install -r examples/trl_sql_agent/requirements.txt
export PYTHONPATH="$PWD/sdk/python"
python examples/trl_sql_agent/train.py --output tmp/trl-run
```

首次运行需要下载公开模型。请使用单进程和新的输出目录。训练器依次选择 CUDA、Apple MPS 或 CPU。训练过程不需要外部模型 API，也不要求沙箱有 GPU。默认最多并发使用 4 个沙箱。

- `summary.json` 记录三次评测中返回数值、查询结果正确、最终回答也正确的题数，以及组内奖励有差异的 GRPO 组数。
- `trajectories.jsonl` 每行记录一次交互，包括问题、模型或示范 SQL、沙箱 ID、工具结果、回答和奖励。可按 `phase` 区分 `base`、`demo`、`sft`、`grpo` 和 `final`。
- `sft/`、`grpo/` 分别保存两个阶段的 LoRA 适配器。下面的命令会加载保存的权重，在新沙箱中重跑全部留出题。

```bash
python examples/trl_sql_agent/train.py --evaluate tmp/trl-run/grpo --output tmp/trl-replay
```

## 训练和评分

1. [数据准备](environment.py)读取[首命令压测记录](../../benchmark/kind-20261205-ms.json)中的 640 个延迟值。`now` 和 `idle` 分别是历史记录中的补齐即发组和空闲组，各有 20 批，每批并发 16。训练时直接查询已有样本。每批生成最小值、最大值和平均值三个问题。第 3、7、12、18 批只用于评测，训练和评测分别有 96 和 24 道题。问题和示范 SQL 由规则生成。
2. [工具服务](sql_tool.py)在一个进程里建立两个只读的内存数据库，分别存放训练和评测数据。Kontinue 等到服务就绪后保存内存模板。每次调用都从模板恢复一个独立沙箱，运行固定的 curl 命令，经标准输入传入模型输出。只有匹配单表、单批次聚合语法的 SQL 会交给 SQLite。调用方选择数据库，模型不能切换数据集。
3. [监督微调](train.py)先在沙箱中执行 96 条示范查询，用 Python 独立核对结果。每条轨迹拆成写 SQL 和读结果作答两个样本，只对相应的模型输出计算损失。示范题直接给出表名或统计量名称中的一项。
4. 在线训练要求模型同时从时间描述选择表、从自然语言选择聚合函数。每步为同一道训练题采样 4 条轨迹。TRL 用组内相对奖励更新策略。工具返回的内容通过 `env_mask` 从损失中排除。基础模型、SFT 和 GRPO 的评测都使用相同的留出题和贪心解码。
5. 查询无效或无数据得 0 分，返回错误数值得 0.25 分，数值正确但最终回答有误得 0.75 分，两者都正确得 1 分。训练器用原始样本计算参考值，容许工具保留三位小数时的舍入误差。沙箱或网络故障会中止运行。上下文管理器负责释放沙箱和本次创建的模板。

只检查数据划分、SQL 限制、评分和异常清理时，可以运行 `PYTHONPATH=sdk/python python3 -m unittest discover -s examples/trl_sql_agent`。这组测试不依赖模型或集群。
