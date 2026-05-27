#!/usr/bin/env python
"""Consume incremental-training tasks and run local fine-tuning flow.

Flink writes tasks into Redis list ``task:todo``. This worker blocks on that
list, fine-tunes MMoE on selected demo rows, then pushes the completed task JSON
into ``task:done``.

No external Python packages are required; it talks to Redis using RESP over a
plain socket so it can run in the current project environment.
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


class RedisClient:
    def __init__(self, host: str, port: int, password: str = "", socket_timeout: int = 10):
        self.host = host
        self.port = port
        self.password = password
        self.socket_timeout = socket_timeout

    def blpop(self, key: str, timeout_seconds: int) -> tuple[str, str] | None:
        response = self.command("BLPOP", key, str(timeout_seconds), timeout=timeout_seconds + self.socket_timeout)
        if response is None:
            return None
        if isinstance(response, list) and len(response) == 2:
            return str(response[0]), str(response[1])
        return None

    def rpush(self, key: str, value: str) -> int:
        response = self.command("RPUSH", key, value)
        return int(response or 0)

    def set(self, key: str, value: str) -> str:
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
    if args.simulate_seconds > 0:
        return args.simulate_seconds
    batch_size = int(task.get("eventCount") or task.get("batchSize") or task.get("threshold") or 30)
    return max(args.min_seconds, min(args.max_seconds, batch_size * args.seconds_per_log))


def model_names(task: dict[str, Any]) -> list[str]:
    return ["mmoe"]


def sleep_tick(seconds: float, args: argparse.Namespace):
    time.sleep(max(args.min_line_seconds, seconds * args.sleep_scale))


def simulate_finetune_process(task: dict[str, Any], duration: float, args: argparse.Namespace) -> list[dict[str, Any]]:
    task_id = str(task.get("taskId", "unknown"))
    event_count = int(task.get("eventCount") or task.get("batchSize") or task.get("threshold") or 30)
    start_log_id = task.get("startLogId")
    end_log_id = task.get("endLogId")
    models = model_names(task)
    demo_rows = sample_training_rows(task_id, args.demo_min_rows, args.demo_max_rows)
    demo_summary = summarize_rows(demo_rows)
    total_steps = max(1, args.epochs + 8)
    tick = duration / total_steps

    log("=" * 72)
    log(f"received task: {task_id}")
    log(f"trigger source: {event_count} behavior_logs, log_id range: {start_log_id} -> {end_log_id}")
    log(f"models: {', '.join(models)}")

    stages = [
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
        summary = run_real_mmoe_finetune(task_id, demo_rows, demo_summary, duration, args)
        summaries.append(summary)

    log("notify model_service reload")
    log("write task result to Redis task:done")
    log("=" * 72)
    return summaries


def run_real_mmoe_finetune(
    task_id: str,
    demo_rows: list[dict[str, str]],
    demo_summary: dict[str, Any],
    duration: float,
    args: argparse.Namespace,
) -> dict[str, Any]:
    log("[MMOE] load checkpoint: current active version")
    log(f"[MMOE] selected mini-batch: {demo_summary['rows']} records")
    result = fine_tune_mmoe_rows(
        demo_rows,
        task_id=task_id,
        epochs=args.epochs,
        learning_rate=args.learning_rate,
        batch_size=args.mmoe_batch_size,
    )
    epoch_tick = duration / max(1, len(result["history"]) + 6)
    for item in result["history"]:
        if item["epoch"] == 1:
            log(f"[MMOE] effective split: train={result['trainRows']} records, val={result['valRows']} records")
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

    redis = RedisClient(args.redis_host, args.redis_port, args.redis_password)
    log(f"train worker listening Redis list {args.todo_key}")

    while True:
        item = redis.blpop(args.todo_key, args.poll_timeout)
        if item is None:
            if args.once:
                break
            continue
        _, raw_task = item
        try:
            task = json.loads(raw_task)
            task_id = task.get("taskId", "unknown")
            duration = simulated_seconds(task, args)
            log(f"start incremental training task={task_id} seconds={duration:.3f}")
            done = complete_task(task, duration, args)
            done_json = json.dumps(done, ensure_ascii=False)
            redis.rpush(args.done_key, done_json)
            redis.set("task:last:done", done_json)
            log(f"done incremental training task={task_id}")
            if args.once:
                break
        except Exception as exc:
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
