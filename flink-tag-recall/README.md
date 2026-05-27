# flink-tag-recall

标签召回 Flink 作业。

现在不再使用 MySQL CDC。后端会把交互日志写入 Kafka `nova_behavior_logs`，把用户修改兴趣标签事件写入 Kafka `nova_user_tag_events`。本作业同时消费这两个 topic，根据用户兴趣标签和本次交互视频的 `tag_name` 做标签召回，然后写入 Redis 和 Kafka。

## 链路

```text
后端 behavior_logs
        |
        | Kafka: nova_behavior_logs
        v
后端 users.interest_tags 修改
        |
        | Kafka: nova_user_tag_events
        v
UserInterestTagRecallJob
        |-- JDBC 定期读取 users.interest_tags
        |-- JDBC 定期刷新 videos 候选池
        |-- 标签匹配 + 热度 + 新鲜度打分
        |
        |-- Redis: recall:tag:user:{userCode}
        |-- Redis: recall:tag:detail:{userCode}:{videoCode}
        `-- Kafka: nova_recall_tag
```

## 需要的 topic

```text
nova_behavior_logs
nova_user_tag_events
nova_recall_tag
```

如果同时跑协同过滤和增量训练，还需要：

```text
nova_recall_cf
nova_train_tasks
```

## 打包

```bash
mvn -DskipTests package
```

## Flink UI 参数

Entry Class:

```text
com.example.nova.flink.tag.UserInterestTagRecallJob
```

Program Arguments:

```text
--kafka-bootstrap node1.itcast.cn:9092 --behavior-topic nova_behavior_logs --tag-topic nova_user_tag_events --kafka-group-id nova-tag-recall --kafka-startup-mode latest --kafka-topic nova_recall_tag --mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --redis-host 192.168.88.1 --redis-port 6379 --top-n 20 --ignore-exposure true --parallelism 1
```

说明：

- `--behavior-topic` 是后端交互日志输入 topic，默认 `nova_behavior_logs`。
- `--tag-topic` 是用户兴趣标签修改事件输入 topic，默认 `nova_user_tag_events`。
- `--kafka-topic` 是标签召回输出 topic，默认 `nova_recall_tag`。
- `--ignore-exposure true` 表示只用真实交互触发标签召回，不用曝光日志触发。
- `--kafka-startup-mode latest` 只消费作业启动后的新日志；测试历史数据可改成 `earliest`。

## Redis 输出

```text
recall:tag:user:{userCode}
recall:tag:detail:{userCode}:{videoCode}
recall:tag:last:{userCode}
```

`recall:tag:user:{userCode}` 是 Sorted Set，member 是 `videoCode`，score 是标签召回分。
