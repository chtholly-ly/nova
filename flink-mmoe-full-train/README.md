# Flink MMoE Full Train Feature Job

这是 MMoE 全量训练链路的真实数据版 Flink 批处理任务。

## 作用

Flink 不训练模型，只负责把 Hive 历史数据加工成 MMoE 可训练样本：

```text
Hive mmoe_interactions / mmoe_categories
  -> map 字段解析
  -> filter 清洗异常样本
  -> join 分类维表
  -> groupBy + aggregate 计算统计特征
  -> map 生成交叉特征并划分 train/test
  -> sink 到 HDFS/Hive 样本目录
  -> Redis 写 full_mmoe_training 任务
```

为了适配本机性能，默认只读取 1000 条：

```text
--sample-limit 1000
```

## Entry Class

```text
com.example.nova.flink.mmoe.MmoeFullFeatureBatchJob
```

## Flink 参数

```text
--interaction-path hdfs:///user/hive/warehouse/nova_mmoe.db/mmoe_interactions --category-path hdfs:///user/hive/warehouse/nova_mmoe.db/mmoe_categories --output hdfs:///user/nova_mmoe/flink/full_train --dt 2026-05-28 --sample-limit 1000 --redis-host 192.168.88.1 --redis-port 6379 --task-todo-key task:full:todo --parallelism 1
```

## Python Worker

```bash
python models/full_train_worker.py --redis-host 192.168.88.1 --redis-port 6379 --todo-key task:full:todo --done-key task:full:done --failed-key task:full:failed --epochs 2 --batch-size 32 --once
```

Python 会读取 Redis 任务里的：

```text
trainSamplesPath
testSamplesPath
```

然后真实使用 Flink 输出的样本训练 MMoE。
