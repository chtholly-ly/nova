# flink-pearson-cf

## Kafka Mode

The job now consumes backend behavior events from Kafka instead of MySQL CDC.

Input topic:

```text
nova_behavior_logs
```

Output topic:

```text
nova_recall_cf
```

Flink Web UI Program Arguments:

```text
--kafka-bootstrap node1.itcast.cn:9092 --behavior-topic nova_behavior_logs --kafka-group-id nova-pearson-cf --kafka-startup-mode latest --kafka-topic nova_recall_cf --mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --redis-host 192.168.88.1 --redis-port 6379 --top-n 20 --max-neighbors 50 --parallelism 1
```

实时监听用户行为日志，增量维护用户-视频评分向量，计算皮尔逊相似度做协同过滤召回，并写入 Redis + Kafka。

## 链路

```text
MySQL behavior_logs
        |
        | Flink CDC
        v
PearsonCollaborativeFilteringJob
        |-- 行为转隐式评分
        |-- 实时维护 user -> video -> score
        |-- 基于共同视频计算 Pearson 相似用户
        |-- 推荐相似用户喜欢、当前用户未看过的视频
        |
        |-- Redis: recall:cf:user:{userId}
        |-- Redis: recall:cf:detail:{userId}:{videoId}
        `-- Kafka: nova_recall_cf
```

## 打包

```bash
mvn -DskipTests package
```

## 提交示例

IP 要站在 Flink TaskManager 的视角填写。

```bash
flink run -c com.example.nova.flink.cf.PearsonCollaborativeFilteringJob \
  target/flink-pearson-cf-0.0.1-SNAPSHOT.jar \
  --mysql-host 192.168.88.1 \
  --mysql-port 3306 \
  --mysql-user flink_cdc \
  --mysql-password flink_cdc_123 \
  --mysql-database nova \
  --behavior-table behavior_logs \
  --redis-host 192.168.88.1 \
  --redis-port 6379 \
  --kafka-bootstrap 192.168.88.1:9092 \
  --kafka-topic nova_recall_cf \
  --top-n 20 \
  --max-neighbors 50 \
  --parallelism 1
```

## Redis 输出

```text
recall:cf:user:{userId}
```

Sorted Set，member 是 `videoId`，score 是协同过滤分。

```text
recall:cf:detail:{userId}:{videoId}
recall:cf:last:{userId}
```

JSON 明细，便于调试。

## Kafka 输出

topic 默认：

```text
nova_recall_cf
```

消息结构：

```json
{
  "type": "pearson_cf_recall",
  "userId": "u0001",
  "triggerVideoId": "v1001",
  "triggerScore": 6.5,
  "neighbors": [
    { "userId": "u0002", "similarity": 0.82 }
  ],
  "items": [
    {
      "videoId": "v2001",
      "score": 12.3,
      "neighborCount": 4,
      "bestSimilarity": 0.82
    }
  ]
}
```

## 注意

- 当前实现是 demo 友好的内存状态版本，建议先 `--parallelism 1` 跑通链路。
- 生产化时建议把状态改成 Flink keyed state / broadcast state，并接 RocksDB state backend。
- 皮尔逊需要共同视频数不少于 2，否则相似度为 0。
- 最终推荐接口还需要合并 `recall:tag:*` 和 `recall:cf:*`，并过滤已看、私密、下架视频，再进入模型打分。
