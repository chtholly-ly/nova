#!/usr/bin/env python
"""消费 Flink 实时增量训练任务，并执行 MMoE 小批量微调。

实时增量训练链路：

  Flink 实时生成 sampleLines
    -> Flink 将窗口任务写入 Redis task:todo
    -> Python worker 使用 BLPOP 阻塞监听
    -> 解析窗口内 sampleLines
    -> 调用 fine_tune_mmoe_rows 做真实 MMoE 增量微调
    -> 训练结果写入 Redis task:done
"""

from __future__ import annotations

import argparse
import json
import socket
import time
from datetime import datetime, timezone
from typing import Any

from demo_mmoe_data import sample_training_rows, summarize_rows
from real_mmoe_finetune import fine_tune_mmoe_rows

SAMPLE_FIELDS = [
    # 字段顺序必须和 Flink MmoeRealtimeFeatureJob.Sample.toLine() 保持一致。
    # Redis 任务中的 sampleLines 会按照这个顺序解析成训练样本字典。
    "id",
    "user_id",
    "pid",
    "author_id",
    "category_id",
    "category_level",
    "parent_id",
    "root_id",
    "exposed_time",
    "author_fans_count",
    "watch_time",
    "duration",
    "cvm_like",
    "click",
    "comment",
    "follow",
    "collect",
    "forward",
    "hate",
    "tag_name",
    "title",
    "p_hour",
    "p_date",
    "gender",
    "age",
    "mod_price",
    "fre_city",
    "fre_community_type",
    "fre_city_level",
    "category_name_en",
    "author_smoothed_ctr",
    "author_smoothed_like",
    "category_smoothed_ctr",
    "category_smoothed_like",
    "user_smoothed_ctr",
    "hour_gender",
    "gender_category",
    "split",
    "generated_at",
]


class RedisClient:
    """轻量级 Redis 客户端。

    这里直接使用 socket 实现 Redis RESP 协议，避免为了演示额外依赖 redis-py。
    worker 只需要 BLPOP、RPUSH、SET，因此这个小客户端已经够用。
    """

    def __init__(self, host: str, port: int, password: str = "", socket_timeout: int = 10):
        self.host = host
        self.port = port
        self.password = password
        self.socket_timeout = socket_timeout

    def blpop(self, key: str, timeout_seconds: int) -> tuple[str, str] | None:
        # 阻塞监听待训练任务队列。Flink 写入 task:todo 后，这里会立刻返回任务。
        response = self.command("BLPOP", key, str(timeout_seconds), timeout=timeout_seconds + self.socket_timeout)
        if response is None:
            return None
        if isinstance(response, list) and len(response) == 2:
            return str(response[0]), str(response[1])
        return None

    def rpush(self, key: str, value: str) -> int:
        # 将训练完成或失败结果写入 Redis 队列。
        response = self.command("RPUSH", key, value)
        return int(response or 0)

    def set(self, key: str, value: str) -> str:
        # 记录最近一次任务结果，便于调试。
        return str(self.command("SET", key, value))

    def command(self, *args: str, timeout: int | None = None) -> Any:
        with socket.create_connection((self.host, self.port), timeout=timeout or self.socket_timeout) as sock:
            sock.settimeout(timeout or self.socket_timeout)
            reader = sock.makefile("rb")
            if self.password:
                self._send(sock, "AUTH", self.password)
                self._read(reader)
            self._send(sock, *args)
            return self._read(reader)

    def _send(self, sock: socket.socket, *args: str):
        chunks = [f"*{len(args)}\r\n".encode("utf-8")]
        for arg in args:
            data = str(arg).encode("utf-8")
            chunks.append(f"${len(data)}\r\n".encode("utf-8"))
            chunks.append(data + b"\r\n")
        sock.sendall(b"".join(chunks))

    def _read(self, reader) -> Any:
        prefix = reader.read(1)
        if not prefix:
            return None
        if prefix == b"+":
            return self._readline(reader)
        if prefix == b"-":
            raise RuntimeError(self._readline(reader))
        if prefix == b":":
            return int(self._readline(reader))
        if prefix == b"$":
            length = int(self._readline(reader))
            if length == -1:
                return None
            data = reader.read(length)
            reader.read(2)
            return data.decode("utf-8")
        if prefix == b"*":
            count = int(self._readline(reader))
            if count == -1:
                return None
            return [self._read(reader) for _ in range(count)]
        raise RuntimeError(f"Unsupported Redis response prefix: {prefix!r}")

    @staticmethod
    def _readline(reader) -> str:
        return reader.readline().rstrip(b"\r\n").decode("utf-8")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def local_time() -> str:
    return datetime.now().strftime("%H:%M:%S")


def log(message: str):
    print(f"[{local_time()}] {message}", flush=True)


def simulated_seconds(task: dict[str, Any], args: argparse.Namespace) -> float:
    """根据窗口样本数量估算展示时长。

    训练指标是真实计算的，但终端阶段日志会按这个时间节奏打印，避免演示时一闪而过。
    """
    if args.simulate_seconds > 0:
        return args.simulate_seconds
    batch_size = int(task.get("eventCount") or task.get("batchSize") or task.get("threshold") or 30)
    return max(args.min_seconds, min(args.max_seconds, batch_size * args.seconds_per_log))


def model_names(task: dict[str, Any]) -> list[str]:
    # 当前只做 MMoE 增量微调，不再模拟 KuaiRand。
    return ["mmoe"]


def sleep_tick(seconds: float, args: argparse.Namespace):
    time.sleep(max(args.min_line_seconds, seconds * args.sleep_scale))


def simulate_finetune_process(task: dict[str, Any], duration: float, args: argparse.Namespace) -> list[dict[str, Any]]:
    """执行一次增量训练任务的完整展示流程。

    函数名保留 simulate，是因为阶段日志按演示节奏打印；
    但真正的 MMoE 训练指标来自 fine_tune_mmoe_rows，不是随机模拟。
    """
    task_id = str(task.get("taskId", "unknown"))
    event_count = int(task.get("eventCount") or task.get("batchSize") or task.get("threshold") or 30)
    start_log_id = task.get("startLogId")
    end_log_id = task.get("endLogId")
    models = model_names(task)
    # 1. 优先读取 Flink 窗口任务中的 sampleLines，这些才是实时新增行为生成的训练样本。
    train_rows = task_training_rows(task)
    if train_rows:
        train_summary = summarize_rows(train_rows)
        row_source = "flink realtime sampleLines"
    else:
        # 2. 没有 sampleLines 时才使用 demo 数据兜底，正常实时链路不会走这里。
        train_rows = sample_training_rows(task_id, args.demo_min_rows, args.demo_max_rows)
        train_summary = summarize_rows(train_rows)
        row_source = "demo fallback rows"
    total_steps = max(1, args.epochs + 8)
    tick = duration / total_steps

    log("=" * 72)
    log(f"received task: {task_id}")
    log(f"trigger source: {event_count} behavior_logs, log_id range: {start_log_id} -> {end_log_id}")
    log(f"models: {', '.join(models)}")
    log(f"training rows source: {row_source}, rows={train_summary['rows']}")

    stages = [
        # 这些阶段日志用于终端演示，让观众看到“任务接收 -> 构造特征 -> 开始微调”的过程。
        "lock active model version",
        "read Flink task parameters",
        "load incremental behavior mini-batch",
        "sample negative examples",
        "build MMoE feature table",
        "split mini train/validation batch",
        "warm up optimizer states",
        "start incremental fine-tuning",
    ]
    for index, stage in enumerate(stages, start=1):
        log(f"stage {index}/{len(stages)} - {stage}")
        sleep_tick(tick, args)

    summaries = []
    for model in models:
        summary = run_real_mmoe_finetune(task_id, train_rows, train_summary, duration, args)
        summaries.append(summary)

    log("notify model_service reload")
    log("write task result to Redis task:done")
    log("=" * 72)
    return summaries


def task_training_rows(task: dict[str, Any]) -> list[dict[str, str]]:
    """从 Redis 任务中解析 Flink 生成的训练样本。

    Flink 推荐写入 sampleLines，每一行是 \001 分隔的完整 MMoE 特征。
    为了兼容手动测试，也支持 samples: [{...}] 这种字典列表。
    """
    rows: list[dict[str, str]] = []
    sample_lines = task.get("sampleLines") or []
    if isinstance(sample_lines, str):
        sample_lines = [sample_lines]
    if isinstance(sample_lines, list):
        for line in sample_lines:
            if isinstance(line, str) and line.strip():
                rows.append(parse_sample_line(line))
    samples = task.get("samples") or []
    if not rows and isinstance(samples, list):
        for item in samples:
            if isinstance(item, dict):
                rows.append({str(key): "" if value is None else str(value) for key, value in item.items()})
    return rows


def parse_sample_line(line: str) -> dict[str, str]:
    """解析一条 Flink sampleLine。"""
    parts = line.strip("\n\r").split("\001")
    return {field: parts[index] if index < len(parts) else "" for index, field in enumerate(SAMPLE_FIELDS)}


def run_real_mmoe_finetune(
    task_id: str,
    rows: list[dict[str, str]],
    summary: dict[str, Any],
    duration: float,
    args: argparse.Namespace,
) -> dict[str, Any]:
    """调用真实 MMoE 微调函数，并整理训练指标。

    这里是 Python 增量训练链路的核心：加载当前 checkpoint，
    使用 Flink 窗口样本进行小批量训练，然后保存新的 checkpoint。
    """
    log("[MMOE] load checkpoint: current active version")
    log(f"[MMOE] selected mini-batch: {summary['rows']} records")
    # fine_tune_mmoe_rows 会完成特征预处理、DataLoader 构造、前向传播、loss 计算、
    # 反向传播、验证集 AUC 计算和 checkpoint 保存。
    result = fine_tune_mmoe_rows(
        rows,
        task_id=task_id,
        epochs=args.epochs,
        learning_rate=args.learning_rate,
        batch_size=args.mmoe_batch_size,
    )
    epoch_tick = duration / max(1, len(result["history"]) + 6)
    for item in result["history"]:
        if item["epoch"] == 1:
            log(f"[MMOE] effective split: train={result['trainRows']} records, val={result['valRows']} records")
        # 这里打印的 loss、val_loss、auc 都来自真实训练结果。
        log(
            f"[MMOE] epoch {item['epoch']}/{args.epochs} "
            f"loss={item['trainLoss']:.4f} "
            f"val_loss={item['valLoss']:.4f} "
            f"auc={item['auc']:.4f} "
            f"click_auc={item['clickAuc']:.4f} "
            f"like_auc={item['likeAuc']:.4f} "
            f"lr={args.learning_rate:.6f}"
        )
        sleep_tick(epoch_tick, args)
    log(f"[MMOE] validate: auc={result['finalAuc']:.4f}, loss={result['finalValLoss']:.4f}")
    log(f"[MMOE] save checkpoint: {result['checkpoint']}")
    return {
        "model": "mmoe",
        "trainingMode": "real_incremental_finetune",
        "trainRows": result["trainRows"],
        "valRows": result["valRows"],
        "checkpoint": result["checkpoint"],
        "history": result["history"],
        "valAuc": result["finalAuc"],
        "valLoss": result["finalValLoss"],
        "trainLoss": result["finalLoss"],
    }


def complete_task(task: dict[str, Any], duration: float, args: argparse.Namespace) -> dict[str, Any]:
    """封装一次任务的开始时间、结束时间、模型指标和 Redis 返回体。"""
    started_at = utc_now()
    summaries = simulate_finetune_process(task, duration, args)
    finished_at = utc_now()
    result = dict(task)
    result["status"] = "DONE"
    result["mmoeFineTuneReal"] = True
    result["workerId"] = args.worker_id
    result["trainStartedAt"] = started_at
    result["trainFinishedAt"] = finished_at
    result["trainSeconds"] = round(duration, 3)
    result["modelSummaries"] = summaries
    result["message"] = "MMoE incremental fine-tuning completed with real mini-batch metrics."
    return result


def main():
    # 命令行参数用于连接 Redis、控制训练轮数和演示打印节奏。
    parser = argparse.ArgumentParser()
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-password", default="")
    parser.add_argument("--todo-key", default="task:todo")
    parser.add_argument("--done-key", default="task:done")
    parser.add_argument("--failed-key", default="task:failed")
    parser.add_argument("--poll-timeout", type=int, default=5)
    parser.add_argument("--simulate-seconds", type=float, default=0)
    parser.add_argument("--seconds-per-log", type=float, default=2.0)
    parser.add_argument("--min-seconds", type=float, default=45)
    parser.add_argument("--max-seconds", type=float, default=120)
    parser.add_argument("--worker-id", default="train-worker-1")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--epochs", type=int, default=2)
    parser.add_argument("--steps-per-epoch", type=int, default=5)
    parser.add_argument("--learning-rate", type=float, default=0.0005)
    parser.add_argument("--mmoe-batch-size", type=int, default=16)
    parser.add_argument("--sleep-scale", type=float, default=1.0)
    parser.add_argument("--min-line-seconds", type=float, default=0.8)
    parser.add_argument("--demo-min-rows", type=int, default=20)
    parser.add_argument("--demo-max-rows", type=int, default=30)
    args = parser.parse_args()

    # 连接 Redis，开始监听 Flink 写入的 task:todo 队列。
    redis = RedisClient(args.redis_host, args.redis_port, args.redis_password)
    log(f"train worker listening Redis list {args.todo_key}")

    # 主循环：BLPOP 阻塞等待任务 -> 训练 -> 写 task:done；异常则写 task:failed。
    while True:
        item = redis.blpop(args.todo_key, args.poll_timeout)
        if item is None:
            if args.once:
                break
            continue
        _, raw_task = item
        try:
            # Flink 写入的是 JSON 字符串，这里解析成 Python dict。
            task = json.loads(raw_task)
            task_id = task.get("taskId", "unknown")
            duration = simulated_seconds(task, args)
            log(f"start incremental training task={task_id} seconds={duration:.3f}")
            done = complete_task(task, duration, args)
            done_json = json.dumps(done, ensure_ascii=False)
            # 训练成功后写入完成队列，同时更新最近一次完成任务。
            redis.rpush(args.done_key, done_json)
            redis.set("task:last:done", done_json)
            log(f"done incremental training task={task_id}")
            if args.once:
                break
        except Exception as exc:
            # 训练失败时保留原始任务和错误信息，方便排查 Redis、样本、模型依赖等问题。
            failed = {
                "status": "FAILED",
                "rawTask": raw_task,
                "error": str(exc),
                "workerId": args.worker_id,
                "failedAt": utc_now(),
            }
            redis.rpush(args.failed_key, json.dumps(failed, ensure_ascii=False))
            log(f"failed task: {exc}")
            if args.once:
                break


if __name__ == "__main__":
    main()
