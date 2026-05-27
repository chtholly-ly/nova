#!/usr/bin/env python
"""Listen for full-training tasks and run a demo MMoE full-train flow.

The Flink batch job pushes a JSON task into Redis after it has generated mock
Hive/HDFS feature outputs. This worker consumes that task, logs the Hive paths
it would read in production, then trains with the bundled MMoE demo data so the
course-design flow can run without depending on real Hive rows.
"""

from __future__ import annotations

import argparse
import json
import socket
import time
from datetime import datetime, timezone
from typing import Any

from demo_mmoe_data import load_demo_rows, demo_source_path, summarize_rows
from real_mmoe_finetune import fine_tune_mmoe_rows


class RedisClient:
    def __init__(self, host: str, port: int, password: str = "", socket_timeout: int = 10):
        self.host = host
        self.port = port
        self.password = password
        self.socket_timeout = socket_timeout

    def blpop(self, key: str, timeout_seconds: int) -> tuple[str, str] | None:
        response = self.command("BLPOP", key, str(timeout_seconds), timeout=timeout_seconds + self.socket_timeout)
        if isinstance(response, list) and len(response) == 2:
            return str(response[0]), str(response[1])
        return None

    def rpush(self, key: str, value: str) -> int:
        return int(self.command("RPUSH", key, value) or 0)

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


def log(message: str):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def is_full_mmoe_task(task: dict[str, Any]) -> bool:
    return str(task.get("type", "")).lower() == "full_mmoe_training" and str(task.get("model", "")).lower() == "mmoe"


def run_full_training(task: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    task_id = str(task.get("taskId") or f"full-mmoe-{int(time.time())}")
    started_at = utc_now()

    log("=" * 72)
    log(f"received full MMoE task: {task_id}")
    log(f"pretend read Hive database: {task.get('hiveDatabase', 'nova')}")
    log(f"pretend read source table: {task.get('sourceTable', 'ods_behavior_logs_csv')}")
    log(f"pretend read Flink train samples: {task.get('trainSamplesPath', '')}")
    log("actual demo mode: use bundled models/MMoE/dataset rows")

    rows = load_demo_rows(args.demo_rows)
    if args.max_train_rows > 0:
        rows = rows[: args.max_train_rows]
    summary = summarize_rows(rows)
    if len(rows) < 4:
        raise ValueError("MMoE bundled demo data is too small for training")

    log(f"demo source: {demo_source_path()}")
    log(
        "demo rows: "
        f"{summary['rows']}, users={summary['uniqueUsers']}, items={summary['uniqueItems']}, "
        f"clicks={summary['clicks']}, likes={summary['likes']}"
    )
    log("start MMoE full training simulation")

    result = fine_tune_mmoe_rows(
        rows,
        task_id=task_id,
        epochs=args.epochs,
        learning_rate=args.learning_rate,
        batch_size=args.batch_size,
    )

    for item in result["history"]:
        log(
            f"[MMOE-FULL] epoch {item['epoch']}/{args.epochs} "
            f"loss={item['trainLoss']:.4f} val_loss={item['valLoss']:.4f} "
            f"auc={item['auc']:.4f} click_auc={item['clickAuc']:.4f} like_auc={item['likeAuc']:.4f}"
        )

    finished_at = utc_now()
    done = dict(task)
    done.update({
        "status": "DONE",
        "trainingMode": "demo_full_mmoe_train",
        "workerId": args.worker_id,
        "trainStartedAt": started_at,
        "trainFinishedAt": finished_at,
        "demoDataSource": demo_source_path(),
        "demoSummary": summary,
        "modelSummary": {
            "model": "mmoe",
            "trainRows": result["trainRows"],
            "valRows": result["valRows"],
            "checkpoint": result["checkpoint"],
            "valAuc": result["finalAuc"],
            "valLoss": result["finalValLoss"],
            "trainLoss": result["finalLoss"],
            "history": result["history"],
        },
        "message": "Full MMoE training task completed with bundled demo data.",
    })
    log(f"save checkpoint: {result['checkpoint']}")
    log("write full training result to Redis")
    log("=" * 72)
    return done


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-password", default="")
    parser.add_argument("--todo-key", default="task:full:todo")
    parser.add_argument("--done-key", default="task:full:done")
    parser.add_argument("--failed-key", default="task:full:failed")
    parser.add_argument("--poll-timeout", type=int, default=5)
    parser.add_argument("--worker-id", default="full-train-worker-1")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--epochs", type=int, default=2)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--learning-rate", type=float, default=0.0005)
    parser.add_argument("--demo-rows", type=int, default=0)
    parser.add_argument("--max-train-rows", type=int, default=0)
    args = parser.parse_args()

    redis = RedisClient(args.redis_host, args.redis_port, args.redis_password)
    log(f"full train worker listening Redis list {args.todo_key}")

    while True:
        item = redis.blpop(args.todo_key, args.poll_timeout)
        if item is None:
            if args.once:
                break
            continue

        _, raw_task = item
        try:
            task = json.loads(raw_task)
            if not is_full_mmoe_task(task):
                log(f"skip non-full-MMoE task: {task.get('taskId', 'unknown')}")
                continue
            done = run_full_training(task, args)
            done_json = json.dumps(done, ensure_ascii=False)
            redis.rpush(args.done_key, done_json)
            redis.set("task:last:done", done_json)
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
            log(f"failed full training task: {exc}")
            if args.once:
                break


if __name__ == "__main__":
    main()
