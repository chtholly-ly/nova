#!/usr/bin/env python
"""Consume incremental-training tasks and simulate online fine-tuning.

Flink writes tasks into Redis list ``task:todo``. This worker blocks on that
list, sleeps for a configurable amount of time to simulate model fine-tuning,
then pushes the completed task JSON into ``task:done``.

No external Python packages are required; it talks to Redis using RESP over a
plain socket so it can run in the current project environment.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import time
from datetime import datetime, timezone
from typing import Any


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
    batch_size = int(task.get("batchSize") or task.get("threshold") or 30)
    return max(args.min_seconds, min(args.max_seconds, batch_size * args.seconds_per_log))


def stable_float(seed: str, low: float, high: float) -> float:
    raw = hashlib.md5(seed.encode("utf-8")).hexdigest()[:8]
    ratio = int(raw, 16) / 0xFFFFFFFF
    return low + (high - low) * ratio


def model_names(task: dict[str, Any]) -> list[str]:
    models = task.get("models") or ["mmoe", "kuairand"]
    if isinstance(models, str):
        models = [item.strip() for item in models.split(",")]
    return [str(item).strip() for item in models if str(item).strip()]


def sleep_tick(seconds: float, args: argparse.Namespace):
    time.sleep(max(args.min_line_seconds, seconds * args.sleep_scale))


def simulate_finetune_process(task: dict[str, Any], duration: float, args: argparse.Namespace) -> list[dict[str, Any]]:
    task_id = str(task.get("taskId", "unknown"))
    batch_size = int(task.get("batchSize") or task.get("threshold") or 30)
    start_log_id = task.get("startLogId")
    end_log_id = task.get("endLogId")
    models = model_names(task)
    total_steps = max(1, len(models) * args.epochs * args.steps_per_epoch + 8)
    tick = duration / total_steps

    log("=" * 72)
    log(f"received task: {task_id}")
    log(f"batch: {batch_size} behavior_logs, log_id range: {start_log_id} -> {end_log_id}")
    log(f"models: {', '.join(models)}")

    stages = [
        "lock active model version",
        "load incremental behavior_logs from MySQL",
        "sample recent exposure negatives",
        "build MMoE feature table",
        "build KuaiRand feature table",
        "split mini train/validation batch",
        "warm up optimizer states",
        "start incremental fine-tuning",
    ]
    for index, stage in enumerate(stages, start=1):
        log(f"stage {index}/{len(stages)} - {stage}")
        sleep_tick(tick, args)

    summaries = []
    for model in models:
        model_label = model.upper()
        base_loss = stable_float(f"{task_id}:{model}:loss", 0.52, 0.78)
        base_auc = stable_float(f"{task_id}:{model}:auc", 0.62, 0.76)
        log(f"[{model_label}] load checkpoint: current active version")
        sleep_tick(tick, args)
        for epoch in range(1, args.epochs + 1):
            for step in range(1, args.steps_per_epoch + 1):
                progress = ((epoch - 1) * args.steps_per_epoch + step) / (args.epochs * args.steps_per_epoch)
                loss = max(0.08, base_loss * (1 - 0.38 * progress))
                auc = min(0.99, base_auc + 0.12 * progress)
                lr = args.learning_rate * (1 - 0.45 * progress)
                log(
                    f"[{model_label}] epoch {epoch}/{args.epochs} "
                    f"step {step}/{args.steps_per_epoch} "
                    f"loss={loss:.4f} auc={auc:.4f} lr={lr:.6f}"
                )
                sleep_tick(tick, args)
        new_version = f"sim-{int(time.time())}-{model.lower()}"
        log(f"[{model_label}] validate: auc={min(0.99, base_auc + 0.13):.4f}, loss={max(0.08, base_loss * 0.58):.4f}")
        log(f"[{model_label}] save simulated checkpoint: models/runtime/{model.lower()}/{new_version}")
        summaries.append({
            "model": model.lower(),
            "simulatedVersion": new_version,
            "valAuc": round(min(0.99, base_auc + 0.13), 4),
            "valLoss": round(max(0.08, base_loss * 0.58), 4),
        })
        sleep_tick(tick, args)

    log("notify model_service reload: skipped in simulation")
    log("write task result to Redis task:done")
    log("=" * 72)
    return summaries


def complete_task(task: dict[str, Any], duration: float, args: argparse.Namespace) -> dict[str, Any]:
    started_at = utc_now()
    summaries = simulate_finetune_process(task, duration, args)
    finished_at = utc_now()
    result = dict(task)
    result["status"] = "DONE"
    result["simulated"] = True
    result["workerId"] = args.worker_id
    result["trainStartedAt"] = started_at
    result["trainFinishedAt"] = finished_at
    result["simulatedTrainSeconds"] = round(duration, 3)
    result["modelSummaries"] = summaries
    result["message"] = "Incremental fine-tuning simulated; no model checkpoint was changed."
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
    parser.add_argument("--sleep-scale", type=float, default=1.0)
    parser.add_argument("--min-line-seconds", type=float, default=0.8)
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
            log(f"start simulated training task={task_id} seconds={duration:.3f}")
            done = complete_task(task, duration, args)
            done_json = json.dumps(done, ensure_ascii=False)
            redis.rpush(args.done_key, done_json)
            redis.set("task:last:done", done_json)
            log(f"done simulated training task={task_id}")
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
