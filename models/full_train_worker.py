#!/usr/bin/env python
"""监听 Flink 生成的全量训练任务，并使用 Flink/Hive 样本训练 MMoE。

准离线全量训练链路：

  Sqoop 将 MySQL 历史数据导入 Hive/HDFS
    -> Flink Batch 生成 dws_mmoe_train_samples / dws_mmoe_test_samples
    -> Flink 将训练任务写入 Redis task:full:todo
    -> Python worker 读取训练集/测试集并微调 MMoE
    -> 训练完成结果写入 Redis task:full:done
"""

from __future__ import annotations

import argparse
import importlib
import json
import socket
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from demo_mmoe_data import load_demo_rows, demo_source_path
from real_mmoe_finetune import fine_tune_mmoe_rows


SAMPLE_FIELDS = [
    # 这里的字段顺序必须和 Flink 侧 MmoeFullFeatureBatchJob.Sample.toLine() 完全一致。
    # Python 读取 HDFS 或 MySQL 中的 sample_line 后，会按这个顺序还原成特征字典。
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
    

    def __init__(self, host: str, port: int, password: str = "", socket_timeout: int = 10):
        self.host = host
        self.port = port
        self.password = password
        self.socket_timeout = socket_timeout

    def blpop(self, key: str, timeout_seconds: int) -> tuple[str, str] | None:
        # 阻塞式监听 Redis 队列：没有任务时等待，有任务时立即返回。
        response = self.command("BLPOP", key, str(timeout_seconds), timeout=timeout_seconds + self.socket_timeout)
        if isinstance(response, list) and len(response) == 2:
            return str(response[0]), str(response[1])
        return None

    def rpush(self, key: str, value: str) -> int:
        # 将训练完成结果追加到 done 队列。
        return int(self.command("RPUSH", key, value) or 0)

    def set(self, key: str, value: str) -> str:
        # 记录最近一次训练结果，方便调试或页面展示。
        return str(self.command("SET", key, value))

    def command(self, *args: str, timeout: int | None = None) -> Any:
        # 每次命令新建一个短连接，避免长连接在本地演示中因为超时而断开。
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
    """只消费全量 MMoE 训练任务，跳过其他类型的 Redis 消息。"""
    return str(task.get("type", "")).lower() == "full_mmoe_training" and str(task.get("model", "")).lower() == "mmoe"


def run_full_training(task: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    """执行一个由 Flink Batch 写入 Redis 的全量训练任务。

    Redis 任务本身只保存元数据和样本路径；真正的大样本文件在 HDFS，
    或者保存在 Flink 额外写入的 MySQL 样本表中。
    """
    task_id = str(task.get("taskId") or f"full-mmoe-{int(time.time())}")
    started_at = utc_now()

    log("=" * 72)
    log(f"received full MMoE task: {task_id}")
    log(f"read Flink train samples: {task.get('trainSamplesPath', '')}")
    log(f"read Flink test samples: {task.get('testSamplesPath', '')}")

    # 1. 优先读取 MySQL 样本表。
    # Flink Batch 会把完整 sample_line 写入 MySQL，Python 在本机运行时读取它更稳定。
    if task.get("mysqlSamplesTable") or args.mysql_samples_table:
        table = str(task.get("mysqlSamplesTable") or args.mysql_samples_table)
        dt = str(task.get("dt") or args.dt)
        log(f"read MySQL samples: table={table}, dt={dt}")
        rows = read_mysql_sample_rows(task, args, table, dt, "train", args.max_train_rows)
        test_rows = read_mysql_sample_rows(task, args, table, dt, "test", args.max_test_rows)
    else:
        # 2. 如果没有 MySQL 样本表，就直接读取 Flink 输出到 HDFS 的 train/test 路径。
        # 在大数据节点上运行时，会通过 hdfs dfs -cat 按行读取样本文件。
        rows = read_sample_rows(str(task.get("trainSamplesPath") or args.train_samples_path), args.max_train_rows)
        test_rows = read_sample_rows(str(task.get("testSamplesPath") or args.test_samples_path), args.max_test_rows)

    # 3. 样本不足时的兜底逻辑。
    # 正式演示 Flink 链路时不建议开启 allow-demo-fallback，这样可以保证训练数据来自 Flink。
    if len(rows) < 4 or len(test_rows) < 1:
        if not args.allow_demo_fallback:
            raise ValueError(f"Flink samples are not enough: train={len(rows)}, test={len(test_rows)}")
        log("Flink samples are not enough, fallback to bundled demo data")
        rows = load_demo_rows(args.demo_rows)
        if args.max_train_rows > 0:
            rows = rows[: args.max_train_rows]
        test_rows = []
        log(f"demo source: {demo_source_path()}")

    # 4. 打印训练集和测试集摘要，用于演示时说明“Flink 产出的数据已经被 Python 读取”。
    summary = summarize_training_rows(rows)
    test_summary = summarize_training_rows(test_rows)
    log(
        "train rows: "
        f"{summary['rows']}, users={summary['uniqueUsers']}, items={summary['uniqueItems']}, "
        f"clicks={summary['clicks']}, likes={summary['likes']}"
    )
    log(
        "test rows: "
        f"{test_summary['rows']}, users={test_summary['uniqueUsers']}, items={test_summary['uniqueItems']}, "
        f"clicks={test_summary['clicks']}, likes={test_summary['likes']}"
    )
    log("start MMoE full training")

    # 模型训练。
    # real_mmoe_finetune.py 会加载当前 checkpoint，将样本转换为张量，
    # 然后训练、验证，并保存新的模型 checkpoint。
    result = fine_tune_mmoe_rows(
        rows,
        task_id=task_id,
        epochs=args.epochs,
        learning_rate=args.learning_rate,
        batch_size=args.batch_size,
        validation_rows=test_rows or None,
    )

    # 6. 输出每一轮训练指标，终端里可以看到 loss、val_loss、auc 等真实训练结果。
    for item in result["history"]:
        log(
            f"[MMOE-FULL] epoch {item['epoch']}/{args.epochs} "
            f"loss={item['trainLoss']:.4f} val_loss={item['valLoss']:.4f} "
            f"auc={item['auc']:.4f} click_auc={item['clickAuc']:.4f} like_auc={item['likeAuc']:.4f}"
        )

    finished_at = utc_now()
    # 7. 组织训练完成结果，写回 Redis 的 task:full:done。
    done = dict(task)
    done.update({
        "status": "DONE",
        "trainingMode": "demo_full_mmoe_train",
        "workerId": args.worker_id,
        "trainStartedAt": started_at,
        "trainFinishedAt": finished_at,
        "trainSamplesPath": task.get("trainSamplesPath") or args.train_samples_path,
        "testSamplesPath": task.get("testSamplesPath") or args.test_samples_path,
        "trainSummary": summary,
        "testSummary": test_summary,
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
        "message": "Full MMoE training task completed with Flink/Hive samples.",
    })
    log(f"save checkpoint: {result['checkpoint']}")
    log("write full training result to Redis")
    log("=" * 72)
    return done


def read_sample_rows(path: str, limit: int = 0) -> list[dict[str, str]]:
    """读取 Flink 写出的文本样本，并解析成 MMoE 特征字典。"""
    if not path:
        return []
    rows: list[dict[str, str]] = []
    for line in iter_sample_lines(path):
        text = line.strip("\n\r")
        # 跳过空行以及 HDFS 输出目录中可能出现的隐藏文件标记。
        if not text or text.startswith("_") or text.startswith("."):
            continue
        parts = text.split("\001")
        row = {field: parts[index] if index < len(parts) else "" for index, field in enumerate(SAMPLE_FIELDS)}
        rows.append(row)
        if limit > 0 and len(rows) >= limit:
            break
    return rows


def read_mysql_sample_rows(
    task: dict[str, Any],
    args: argparse.Namespace,
    table: str,
    dt: str,
    split_name: str,
    limit: int = 0,
) -> list[dict[str, str]]:
    """从 Flink 写入的 MySQL 样本表读取 sample_line。

    表里每一行保存一条完整的 MMoE 特征样本，所以这里复用 HDFS 文本样本的解析逻辑。
    """
    if not dt:
        raise ValueError("MySQL sample read requires dt")
    connector = load_mysql_connector()
    host = str(task.get("mysqlHost") or args.mysql_host)
    port = int(task.get("mysqlPort") or args.mysql_port)
    database = str(task.get("mysqlDatabase") or args.mysql_database)
    user = args.mysql_user
    password = args.mysql_password
    rows: list[dict[str, str]] = []

    # 兼容 pymysql 和 mysql.connector 两种驱动，哪个装了就用哪个。
    if connector["type"] == "pymysql":
        connection = connector["module"].connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            charset="utf8mb4",
        )
    else:
        connection = connector["module"].connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            charset="utf8mb4",
        )

    try:
        # 按日期分区 dt 和 split_name 读取 train/test 样本。
        sql = (
            f"SELECT sample_line FROM {table} "
            "WHERE dt = %s AND split_name = %s ORDER BY id"
        )
        params: list[Any] = [dt, split_name]
        if limit > 0:
            sql += " LIMIT %s"
            params.append(limit)
        cursor = connection.cursor()
        cursor.execute(sql, tuple(params))
        for item in cursor.fetchall():
            line = item[0] if isinstance(item, (tuple, list)) else item["sample_line"]
            rows.append(parse_sample_line(str(line)))
        cursor.close()
    finally:
        connection.close()
    return rows


def load_mysql_connector() -> dict[str, Any]:
    """加载可用的 MySQL 驱动，不强制绑定某一个 Python 包。"""
    for module_name, connector_type in [("pymysql", "pymysql"), ("mysql.connector", "mysql.connector")]:
        try:
            return {"module": importlib.import_module(module_name), "type": connector_type}
        except ImportError:
            continue
    raise RuntimeError("Please install a MySQL Python driver first: pip install pymysql")


def parse_sample_line(line: str) -> dict[str, str]:
    """解析一条以 \001 分隔的 Flink 样本行。"""
    parts = line.strip("\n\r").split("\001")
    return {field: parts[index] if index < len(parts) else "" for index, field in enumerate(SAMPLE_FIELDS)}


def iter_sample_lines(path: str):
    """从 HDFS 路径或本地文件逐行读取样本。

    如果路径是 hdfs:// 或 /user/ 开头，就调用 hdfs dfs -cat。
    如果是本地路径，就直接读取本地文件，方便把样本复制到项目中调试。
    """
    if path.startswith("hdfs://") or path.startswith("/user/"):
        # HDFS 目录下通常是 part-00000 这类文件，所以这里使用通配符读取整个目录。
        command = ["hdfs", "dfs", "-cat", path.rstrip("/") + "/*"]
        proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
        assert proc.stdout is not None
        for line in proc.stdout:
            yield line
        _, stderr = proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(f"hdfs dfs -cat failed for {path}: {stderr.strip()}")
        return

    # 本地模式：既支持传入单个文件，也支持传入一个包含 part 文件的目录。
    local = Path(path)
    files = [local] if local.is_file() else sorted(p for p in local.glob("*") if p.is_file() and not p.name.startswith("_"))
    for file in files:
        with file.open("r", encoding="utf-8", newline="") as handle:
            for line in handle:
                yield line


def summarize_training_rows(rows: list[dict[str, str]]) -> dict[str, Any]:
    """统计样本概况，方便演示时说明训练数据规模。"""
    if not rows:
        return {"rows": 0, "clicks": 0, "likes": 0, "uniqueUsers": 0, "uniqueItems": 0}
    return {
        "rows": len(rows),
        "clicks": sum(1 for row in rows if truthy(row.get("click"))),
        "likes": sum(1 for row in rows if truthy(row.get("cvm_like"))),
        "uniqueUsers": len({row.get("user_id") for row in rows if row.get("user_id")}),
        "uniqueItems": len({row.get("pid") for row in rows if row.get("pid")}),
    }


def truthy(value: Any) -> bool:
    return str(value).strip().lower() in {"1", "true", "t", "yes", "y"}


def main():
    # 命令行参数和 Redis 任务字段保持接近。
    # 这样既可以消费 Flink 自动写入的任务，也可以手动传参做演示。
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
    parser.add_argument("--max-test-rows", type=int, default=0)
    parser.add_argument("--train-samples-path", default="")
    parser.add_argument("--test-samples-path", default="")
    parser.add_argument("--mysql-host", default="192.168.88.1")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="")
    parser.add_argument("--mysql-database", default="flink-video")
    parser.add_argument("--mysql-samples-table", default="")
    parser.add_argument("--dt", default="")
    parser.add_argument("--allow-demo-fallback", action="store_true")
    args = parser.parse_args()

    # 连接 Redis，准备监听 Flink 写入的全量训练任务。
    redis = RedisClient(args.redis_host, args.redis_port, args.redis_password)
    log(f"full train worker listening Redis list {args.todo_key}")

    # 主循环：阻塞监听 Redis -> 取出训练任务 -> 执行训练 -> 写回 done/failed 队列。
    while True:
        item = redis.blpop(args.todo_key, args.poll_timeout)
        if item is None:
            if args.once:
                break
            continue

        _, raw_task = item
        try:
            # Redis 中存的是 JSON 字符串，这里反序列化成 Python dict。
            task = json.loads(raw_task)
            if not is_full_mmoe_task(task):
                log(f"skip non-full-MMoE task: {task.get('taskId', 'unknown')}")
                continue
            done = run_full_training(task, args)
            done_json = json.dumps(done, ensure_ascii=False)
            # 训练成功：写入完成队列，同时记录最近一次完成任务。
            redis.rpush(args.done_key, done_json)
            redis.set("task:last:done", done_json)
            if args.once:
                break
        except Exception as exc:
            # 训练失败：保留原始任务和异常信息，便于排查是 HDFS、MySQL 还是模型训练问题。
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
