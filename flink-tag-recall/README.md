# flink-tag-recall

实时监听 `users.interest_tags`，当用户感兴趣分类发生变化时，Flink 重新计算标签召回结果，并写入 Redis + Kafka。

## 链路

```text
MySQL users.interest_tags
        |
        | Flink CDC
        v
UserInterestTagRecallJob
        |-- JDBC 周期刷新 videos 候选池
        |-- 标签匹配 + 热度 + 新鲜度打分
        |
        |-- Redis: recall:tag:user:{userId}
        |-- Redis: recall:tag:detail:{userId}:{videoId}
        `-- Kafka: nova_recall_tag
```

## 打包

```bash
mvn -DskipTests package
```

## 提交示例

IP 必须站在 Flink TaskManager 的视角填写，不能随手写 `127.0.0.1`。

```bash
flink run -c com.example.nova.flink.tag.UserInterestTagRecallJob \
  target/flink-tag-recall-0.0.1-SNAPSHOT.jar \
  --mysql-host 192.168.88.1 \
  --mysql-port 3306 \
  --mysql-user flink_cdc \
  --mysql-password flink_cdc_123 \
  --mysql-database nova \
  --user-table users \
  --redis-host 192.168.88.1 \
  --redis-port 6379 \
  --kafka-bootstrap 192.168.88.1:9092 \
  --kafka-topic nova_recall_tag \
  --top-n 20
```

## Redis 输出

```text
recall:tag:user:{userId}
```

Sorted Set，member 是 `videoId`，score 是标签召回分。

```text
recall:tag:detail:{userId}:{videoId}
recall:tag:last:{userId}
```

JSON 明细，便于调试。

## Kafka 输出

topic 默认：

```text
nova_recall_tag
```

消息结构：

```json
{
  "type": "tag_recall",
  "userId": "u0001",
  "tags": ["游戏", "音乐"],
  "topN": 20,
  "generatedAt": "2026-05-21T00:00:00Z",
  "items": [
    {
      "videoId": "v1001",
      "title": "demo",
      "reason": "matched tags [游戏]",
      "score": 42.1,
      "matchedTags": ["游戏"]
    }
  ]
}
```

## 注意

- MySQL 必须开启 binlog，且 `binlog_format=ROW`。
- `users` 表需要 `interest_tags` 字段，主项目已在 `DatabaseSchemaService` 中自动补列。
- `videos` 不是 CDC 流，本作业默认每 30 秒用 JDBC 刷新一次候选池，可通过 `--video-refresh-ms` 调整。
