# Flink MMoE Realtime Train Feature Job

这个模块是真实增量训练链路的 Flink Streaming 作业：

```text
MySQL mmoe_interactions_1000
  -> Flink CDC 监听新增行
  -> 预热 MySQL 基线 1000 条统计特征
  -> 实时生成 MMoE 训练样本
  -> Kafka 逐条发送训练样本
  -> 20s 滚动窗口汇总样本
  -> Redis 写入增量训练任务
  -> Python train_worker.py 监听 Redis 并 fine-tune MMoE
```

## Entry Class

```text
com.example.nova.flink.mmoe.MmoeRealtimeFeatureJob
```

## Package

```bash
mvn -DskipTests package
```

Jar:

```text
target/flink-mmoe-realtime-train-0.0.1-SNAPSHOT.jar
```

## Kafka Topic

```bash
bash sql/kafka-topics.sh 192.168.88.161:9092
```

Created topic:

```text
nova_mmoe_train_samples
```

## Run

```bash
flink run -c com.example.nova.flink.mmoe.MmoeRealtimeFeatureJob \
  flink-mmoe-realtime-train-0.0.1-SNAPSHOT.jar \
  --mysql-host 192.168.88.1 \
  --mysql-port 3306 \
  --mysql-database flink-video \
  --mysql-table mmoe_interactions_1000 \
  --mysql-user root \
  --mysql-password 'Kishi...015' \
  --baseline-id 1000 \
  --startup-mode latest \
  --window-seconds 20 \
  --min-window-samples 4 \
  --kafka-bootstrap 192.168.88.161:9092 \
  --kafka-topic nova_mmoe_train_samples \
  --redis-host 192.168.88.1 \
  --redis-port 6379 \
  --task-todo-key task:todo \
  --parallelism 1
```

## Python Worker

```bash
python models/train_worker.py \
  --redis-host 192.168.88.1 \
  --redis-port 6379 \
  --todo-key task:todo \
  --done-key task:done \
  --failed-key task:failed \
  --epochs 2
```

`train_worker.py` 会优先读取 Redis 任务中的 `sampleLines`，这些样本来自 Flink 20s 窗口；没有 `sampleLines` 的旧任务才会回退到 demo 数据。
