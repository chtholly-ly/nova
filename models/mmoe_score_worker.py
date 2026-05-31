#!/usr/bin/env python
"""Consume Flink-built MMoE predict samples from Redis and publish scores.

Expected online chain:

  Flink builds MMoE prediction samples
    -> Redis list mmoe:predict:todo
    -> this Python worker scores with MMoE
    -> Kafka topic nova_mmoe_predict_scores
    -> Redis mmoe:predict:user:{mmoeUserId}

Redis task format is JSON. The preferred shape is:

{
  "eventId": "...",
  "triggerUserId": "10003",
  "mmoeUserId": "7313",
  "triggerVideoId": "1011",
  "behaviorType": "click",
  "samples": [
    {"user_id": "7313", "pid": "84199269992", "...": "..."}
  ]
}
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
from datetime import datetime
from typing import Any

from demo_mmoe_data import load_demo_rows, stable_int
from real_mmoe_finetune import predict_mmoe_rows


SAMPLE_FIELDS = [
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
    """Small Redis RESP client used by the realtime inference worker.

    The worker avoids an extra redis-py dependency so it can run in the demo
    environment with only Python standard library plus model dependencies.
    """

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
        response = self.command("RPUSH", key, value)
        return int(response or 0)

    def set(self, key: str, value: str) -> str:
        return str(self.command("SET", key, value))

    def zadd(self, key: str, score: float, member: str) -> int:
        response = self.command("ZADD", key, f"{score:.8f}", member)
        return int(response or 0)

    def expire(self, key: str, seconds: int) -> int:
        response = self.command("EXPIRE", key, str(seconds))
        return int(response or 0)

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


def log(message: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def require_kafka(disable_kafka: bool):
    """Load kafka-python only when Kafka output is enabled."""
    if disable_kafka:
        return None
    try:
        from kafka import KafkaProducer  # type: ignore

        return KafkaProducer
    except ImportError:
        print(
            "Missing dependency: kafka-python\n"
            "Install it with:\n"
            "  python -m pip install kafka-python",
            file=sys.stderr,
            flush=True,
        )
        raise SystemExit(2)


def parse_sample_line(line: str) -> dict[str, str]:
    """Parse Flink/Hive style sample lines into MMoE feature dictionaries."""
    parts = line.strip("\n\r").split("\001")
    return {field: parts[index] if index < len(parts) else "" for index, field in enumerate(SAMPLE_FIELDS)}


def normalize_task(raw_task: str) -> dict[str, Any]:
    task = json.loads(raw_task)
    if not isinstance(task, dict):
        raise ValueError("Redis task must be a JSON object")
    return task


def task_samples(task: dict[str, Any]) -> list[dict[str, Any]]:
    """Collect model samples from a Redis task.

    Realtime inference prefers structured samples generated by Flink. For older
    tasks, sampleLines is also supported. If neither exists, the worker falls
    back to deterministic demo MMoE rows so the pipeline remains demonstrable.
    """
    samples = task.get("samples") or []
    rows: list[dict[str, Any]] = []
    if isinstance(samples, list):
        for item in samples:
            if isinstance(item, dict):
                rows.append(dict(item))

    sample_lines = task.get("sampleLines") or []
    if not rows and isinstance(sample_lines, str):
        sample_lines = [sample_lines]
    if not rows and isinstance(sample_lines, list):
        for line in sample_lines:
            if isinstance(line, str) and line.strip():
                rows.append(parse_sample_line(line))

    if not rows:
        rows = demo_fallback_samples(task)

    user_id = task.get("mmoeUserId") or task.get("user_id") or task.get("userId")
    for row in rows:
        if user_id and not row.get("user_id"):
            row["user_id"] = str(user_id)
    return rows


def demo_fallback_samples(task: dict[str, Any]) -> list[dict[str, Any]]:
    """Build deterministic demo samples when Flink sends only candidate pids."""
    rows = load_demo_rows()
    if not rows:
        return []
    pids = task.get("mmoePids") or task.get("candidatePids") or task.get("pids") or []
    if not isinstance(pids, list):
        return []
    user_id = str(task.get("mmoeUserId") or task.get("user_id") or task.get("userId") or "")
    samples = []
    for index, pid in enumerate(pids):
        pid_text = str(pid).strip()
        if not pid_text:
            continue
        template = dict(rows[stable_int(f"{user_id}:{pid_text}:{index}", len(rows))])
        template["user_id"] = user_id
        template["pid"] = pid_text
        samples.append(template)
    if samples:
        log(f"task has no samples; fallback to demo MMoE rows, samples={len(samples)}")
    return samples


def score_task(task: dict[str, Any]) -> list[dict[str, Any]]:
    """Run MMoE inference and sort items by finalScore."""
    samples = task_samples(task)
    scores = predict_mmoe_rows(samples)
    scores.sort(key=lambda item: float(item.get("finalScore") or 0), reverse=True)
    return scores


def item_payload(task: dict[str, Any], item: dict[str, Any], rank: int) -> dict[str, Any]:
    return {
        "eventId": task.get("eventId") or task.get("taskId") or f"mmoe-{int(time.time() * 1000)}",
        "triggerUserId": task.get("triggerUserId") or task.get("userId"),
        "mmoeUserId": task.get("mmoeUserId") or task.get("user_id") or task.get("userId"),
        "triggerVideoId": task.get("triggerVideoId"),
        "behaviorType": task.get("behaviorType"),
        "pid": item.get("pid"),
        "rank": rank,
        "clickScore": item.get("clickScore"),
        "likeScore": item.get("likeScore"),
        "finalScore": item.get("finalScore"),
        "source": item.get("source") or "python-mmoe-model",
        "generatedAt": datetime.now().isoformat(),
    }


def publish_scores(
    producer,
    redis: RedisClient,
    task: dict[str, Any],
    scores: list[dict[str, Any]],
    args: argparse.Namespace,
) -> dict[str, Any]:
    """Write realtime inference results to Kafka, Redis sorted set, and done list."""
    event_id = str(task.get("eventId") or task.get("taskId") or f"mmoe-{int(time.time() * 1000)}")
    user_id = str(task.get("mmoeUserId") or task.get("user_id") or task.get("userId") or "unknown")
    zset_key = args.user_key_prefix + user_id
    item_messages = []

    for rank, item in enumerate(scores[: args.top_n], start=1):
        payload = item_payload(task, item, rank)
        item_messages.append(payload)
        pid = str(payload.get("pid") or "")
        score = float(payload.get("finalScore") or 0.0)
        if pid:
            redis.zadd(zset_key, score, pid)
        if producer is not None:
            producer.send(args.score_topic, key=event_id, value=payload)

    if producer is not None:
        producer.flush()
    redis.expire(zset_key, args.redis_ttl_seconds)

    result = {
        "eventId": event_id,
        "type": "mmoe_predict_scores",
        "mmoeUserId": user_id,
        "scoreTopic": args.score_topic,
        "scoreCount": len(item_messages),
        "scores": item_messages,
        "createdAt": datetime.now().isoformat(),
    }
    result_json = json.dumps(result, ensure_ascii=False)
    redis.rpush(args.done_key, result_json)
    redis.set("mmoe:predict:last", result_json)
    return result


def top_text(scores: list[dict[str, Any]], limit: int = 5) -> str:
    items = []
    for score in scores[:limit]:
        items.append(f"{score.get('pid')}:{float(score.get('finalScore') or 0):.4f}")
    return ", ".join(items) if items else "-"


def kafka_acks(value: str) -> int | str:
    return int(value) if str(value).isdigit() else value


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-password", default="")
    parser.add_argument("--todo-key", default="mmoe:predict:todo")
    parser.add_argument("--done-key", default="mmoe:predict:done")
    parser.add_argument("--failed-key", default="mmoe:predict:failed")
    parser.add_argument("--poll-timeout", type=int, default=5)
    parser.add_argument("--user-key-prefix", default="mmoe:predict:user:")
    parser.add_argument("--redis-ttl-seconds", type=int, default=3600)
    parser.add_argument("--kafka-bootstrap", default="node1.itcast.cn:9092")
    parser.add_argument("--score-topic", default="nova_mmoe_predict_scores")
    parser.add_argument("--kafka-acks", default="1")
    parser.add_argument("--kafka-linger-ms", type=int, default=0)
    parser.add_argument("--top-n", type=int, default=20)
    parser.add_argument("--disable-kafka", action="store_true")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    KafkaProducer = require_kafka(args.disable_kafka)
    producer = None
    if KafkaProducer is not None:
        producer = KafkaProducer(
            bootstrap_servers=args.kafka_bootstrap,
            acks=kafka_acks(args.kafka_acks),
            linger_ms=args.kafka_linger_ms,
            value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda value: str(value).encode("utf-8") if value is not None else None,
        )
    redis = RedisClient(args.redis_host, args.redis_port, args.redis_password)

    log(
        f"MMoE score worker listening Redis list={args.todo_key}, "
        f"Kafka score topic={args.score_topic}, Redis user key={args.user_key_prefix}*"
    )
    try:
        while True:
            # BLPOP makes this process an event-driven realtime inference worker.
            item = redis.blpop(args.todo_key, args.poll_timeout)
            if item is None:
                if args.once:
                    break
                continue

            _, raw_task = item
            try:
                task = normalize_task(raw_task)
                event_id = str(task.get("eventId") or task.get("taskId") or f"mmoe-{int(time.time() * 1000)}")
                task["eventId"] = event_id
                samples = task_samples(task)
                log(f"REQUEST redis={args.todo_key} event={event_id} samples={len(samples)}")
                # Real MMoE forward inference happens here.
                scores = predict_mmoe_rows(samples)
                scores.sort(key=lambda row: float(row.get("finalScore") or 0), reverse=True)
                result = publish_scores(producer, redis, task, scores, args)
                log(
                    f"SCORE kafka={args.score_topic} redis={args.user_key_prefix}{result['mmoeUserId']} "
                    f"count={result['scoreCount']} top={top_text(scores)}"
                )
                if args.once:
                    break
            except Exception as exc:
                failed = {
                    "status": "FAILED",
                    "rawTask": raw_task,
                    "error": str(exc),
                    "failedAt": datetime.now().isoformat(),
                }
                redis.rpush(args.failed_key, json.dumps(failed, ensure_ascii=False))
                log(f"failed score task: {exc}")
                if args.once:
                    break
    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()
