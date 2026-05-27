# Flink Hive MMoE Full Training Features

这个任务是全量训练链路的 Flink 批处理模拟版：

1. 默认认为 Hive 里的用户特征表、物品特征表、训练样本表都是空的。
2. Flink 在批模式下模拟行为日志，计算用户 embedding、物品 embedding、MMoE 训练样本。
3. 结果写到 HDFS 目录。
4. Flink 再向 Redis `task:full:todo` 写入一条 `full_mmoe_training` 任务。
5. `models/full_train_worker.py` 监听 Redis，收到任务后假装读取 Hive/Flink 输出，实际使用 `models/MMoE/dataset` 自带数据跑 MMoE 全量训练演示。

## Entry Class

```text
com.example.nova.flink.fulltrain.HiveMmoeFeatureBatchJob
```

## Flink 参数示例

```text
--mock true --mock-rows 200 --output hdfs:///user/nova/full_train/mmoe --dt 2026-05-27 --hive-database nova --source-table ods_behavior_logs_csv --redis-host 192.168.88.1 --redis-port 6379 --task-todo-key task:full:todo --parallelism 1
```

如果以后想读真实 Hive 表对应的 HDFS 文件，把 `--mock false`，并传：

```text
--input hdfs:///user/hive/warehouse/nova.db/ods_behavior_logs_csv
```

## Python 全量训练 worker

```bash
python models/full_train_worker.py --redis-host 192.168.88.1 --redis-port 6379 --todo-key task:full:todo --epochs 2 --batch-size 32 --once
```

`--once` 表示只消费一条任务就退出；正式演示可以去掉它，让 Python 一直监听。
