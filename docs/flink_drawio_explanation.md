# flink.drawio.pdf 讲解与本次修改总结

## 一、图中整体含义

`flink.drawio.pdf` 描述的是本项目推荐系统中围绕 Flink、Kafka、Redis、Hive、Python 模型服务搭建的四条链路：

1. Flink Map 算子 + 机器学习模型，实现实时增量推荐。
2. Flink 滚动窗口 + 深度学习模型，实现行为触发的增量微调。
3. Hive 历史日志 + Flink Batch 特征计算 + Python，实现 MMoE 全量训练。
4. ElasticSearch 搜索引擎，实现前端搜索的快速检索。

这四条链路共同支撑“实时召回、模型排序、模型训练、搜索检索”四个能力。

## 二、链路一：实时增量推荐

图中“实时流数据 -> Kafka -> Flink Stream 粗排 -> 模型打分 -> Top20 写入 Kafka/Redis”对应实时推荐主链路。

实时流数据主要包括：

- 用户行为日志：播放、曝光、点赞、收藏、评论、分享、浏览时长等。
- 用户特征数据：用户兴趣标签、年龄、画像等。
- 视频特征数据：视频分类、标签、作者、热度等。

本次修改后，后端在写入 `behavior_logs` 表的同时，会把行为日志包装成 CDC 风格 JSON 写入 Kafka Topic：

```text
nova_behavior_logs
```

Flink 实时作业消费该 Topic 后执行两类召回：

- `flink-pearson-cf`：根据用户行为计算隐式评分，维护用户-视频兴趣向量，使用 Pearson 相似度做协同过滤召回。
- `flink-tag-recall`：根据用户兴趣标签、视频分类、视频标签、热度和新鲜度做基于知识的标签召回。

召回结果会写入：

```text
Kafka:
nova_recall_cf
nova_recall_tag

Redis:
recall:cf:user:{userId}
recall:tag:user:{userId}
```

后端推荐服务再合并多个 Redis 召回结果，交给模型服务进行粗排和精排，最终将 Top20 推荐结果缓存到 Redis。

## 三、链路二：滚动窗口增量微调

图中“Flink 滚动窗口 -> 将窗口内数据送入模型 -> 增量微调模型”对应在线训练触发链路。

本次修改后的 `flink-train-trigger` 会消费 `nova_behavior_logs`，使用处理时间滚动窗口聚合新增行为。默认窗口可以通过参数配置，例如：

```text
--window-minutes 1
```

每个窗口内只要有新增行为，就会生成一个训练任务 JSON，任务内容包含：

- 任务 ID。
- 窗口起止时间。
- 行为数量。
- 起止 `logId`。
- 需要训练的模型名称。

任务写入：

```text
Kafka: nova_train_tasks
Redis: task:todo
```

Python 侧的 `models/train_worker.py` 会监听 Redis 队列，收到任务后执行 MMoE 增量微调演示流程，并将完成结果写入：

```text
Redis: task:done
```

这条链路的作用是让近期用户行为更快反馈到模型参数中，适合演示“实时行为 -> 训练任务 -> 模型微调”的闭环。

## 四、链路三：Hive 历史日志全量训练

图中“定时脚本导入 -> Hive -> Flink Batch -> 模型 Python”对应离线全量训练链路。

本次新增了 `flink-hive-mmoe-features` 模块，用来模拟从 Hive 历史行为表中批量计算 MMoE 训练特征。它的入口类是：

```text
com.example.nova.flink.fulltrain.HiveMmoeFeatureBatchJob
```

该 Batch 作业会生成三类输出：

```text
ads_user_embedding
ads_item_embedding
dws_mmoe_train_samples
```

输出路径默认类似：

```text
hdfs:///user/nova/full_train/mmoe/ads_user_embedding/dt={dt}
hdfs:///user/nova/full_train/mmoe/ads_item_embedding/dt={dt}
hdfs:///user/nova/full_train/mmoe/dws_mmoe_train_samples/dt={dt}
```

随后 Flink 会向 Redis 写入一个全量训练任务：

```text
Redis: task:full:todo
```

Python 侧新增 `models/full_train_worker.py`，监听该队列，读取任务后使用项目自带 MMoE 演示数据执行全量训练流程，并写入：

```text
Redis: task:full:done
```

同时新增 `shell/ods_behavior_logs_csv_daily_import.sh`，用于演示每天从 MySQL 导出 `behavior_logs`，再导入 Hive ODS 表，为离线全量训练准备历史数据。

## 五、链路四：ElasticSearch 快速检索

图中“视频数据 -> ElasticSearch -> 前端搜索”对应搜索链路。

这条链路主要解决用户主动搜索场景：视频基础数据同步到 ES 后，前端搜索请求可以直接走 ES 检索，快速返回候选视频。搜索结果后续也可以接入推荐排序阶段，例如先由 ES 找到候选集，再走精排或重排。

## 六、本次主要修改点

### 1. 后端行为日志接入 Kafka

新增：

```text
backend/src/main/java/com/example/shortvideo/service/BehaviorLogKafkaPublisher.java
```

修改：

```text
backend/src/main/java/com/example/shortvideo/service/BehaviorLogService.java
backend/src/main/resources/application.yml
backend/pom.xml
```

主要变化：

- 后端记录曝光、播放、点赞、收藏等行为时，不只写 MySQL，也会发布 Kafka 消息。
- Kafka 消息使用类似 CDC 的结构，包含 `op`、`table`、`after`、`ts_ms` 等字段。
- 补充了模型训练需要的字段，如 `event_date`、`event_hourmin`、`p_hour`、`watch_time`、`duration`、`click`、`collect`、`category_id`、`tag_name` 等。
- `application.yml` 增加 Kafka 地址、行为日志 Topic、用户标签 Topic 等配置。

### 2. 用户兴趣标签变化接入 Kafka

新增：

```text
backend/src/main/java/com/example/shortvideo/service/UserTagEventKafkaPublisher.java
```

修改：

```text
backend/src/main/java/com/example/shortvideo/service/UserAuthService.java
```

主要变化：

- 用户资料更新时，如果兴趣标签发生变化，会发送 `interest_tags_update` 事件。
- `flink-tag-recall` 可以同时消费行为日志和兴趣标签变更事件，让标签召回更及时。

### 3. Pearson 协同过滤召回改造

修改：

```text
flink-pearson-cf/src/main/java/com/example/nova/flink/cf/PearsonCollaborativeFilteringJob.java
flink-pearson-cf/README.md
```

主要变化：

- 输入从原来的表/示例逻辑调整为消费 Kafka Topic `nova_behavior_logs`。
- 支持从事件中解析 `user_code`、`video_code`，必要时通过 MySQL 做 ID 到 code 的映射。
- 基于行为类型和播放时长计算隐式评分。
- 使用 Pearson 相似度寻找相似用户，并生成协同过滤候选视频。
- 结果写入 Kafka `nova_recall_cf` 和 Redis `recall:cf:user:{userId}`。

### 4. 用户兴趣标签召回改造

修改：

```text
flink-tag-recall/src/main/java/com/example/nova/flink/tag/UserInterestTagRecallJob.java
flink-tag-recall/README.md
flink-tag-recall/sql/kafka-topics.sh
```

主要变化：

- 同时消费 `nova_behavior_logs` 和 `nova_user_tag_events`。
- 定时从 MySQL 刷新用户兴趣标签和公开视频候选池。
- 根据标签匹配、分类匹配、视频热度、新鲜度计算召回分。
- 忽略曝光类事件，避免仅曝光就频繁触发召回。
- 结果写入 Kafka `nova_recall_tag` 和 Redis `recall:tag:user:{userId}`。

### 5. 增量训练触发链路改造

修改：

```text
flink-train-trigger/src/main/java/com/example/nova/flink/train/TrainingTaskTriggerJob.java
flink-train-trigger/README.md
models/train_worker.py
```

主要变化：

- Flink 消费 `nova_behavior_logs`，按滚动处理时间窗口统计新增行为。
- 每个窗口生成 `incremental_finetune` 训练任务。
- 任务写入 Kafka `nova_train_tasks` 和 Redis `task:todo`。
- Python worker 从 Redis 取任务后执行 MMoE 增量微调演示，并写入 `task:done`。

### 6. Hive + Flink Batch 全量训练链路

新增：

```text
flink-hive-mmoe-features/
models/full_train_worker.py
shell/ods_behavior_logs_csv_daily_import.sh
```

主要变化：

- 新增 Flink Batch 作业，模拟读取 Hive ODS 行为日志。
- 计算用户特征、视频特征和 MMoE 训练样本。
- 将全量训练任务写入 Redis `task:full:todo`。
- 新增 Python 全量训练 worker，消费全量任务并执行 MMoE 全量训练演示。

### 7. 模型服务和 MMoE 训练文件调整

修改或新增：

```text
models/model_service.py
models/MMoE/complete_recommendation_system.py
models/MMoE/fine_tune.py
models/MMoE/promote_model.py
models/MMoE/model_artifacts.py
models/MMoE/copy_recent_data.py
models/demo_mmoe_data.py
models/real_mmoe_finetune.py
models/MMoE/models/current/
```

主要变化：

- 模型服务保留 `/rank/mmoe`、`/rank/kuairand`、`/rank/pipeline` 接口。
- MMoE 粗排使用项目自带演示数据生成稳定排序结果。
- KuaiRand 精排阶段在当前数据不完整的情况下保留为模拟排序。
- 新增当前模型目录和微调产物，支撑增量训练、全量训练演示。

## 七、图与代码的对应关系

| 图中模块 | 代码位置 | 说明 |
| --- | --- | --- |
| 实时流数据 | `BehaviorLogService`、`UserAuthService` | 后端产生行为日志和用户标签事件 |
| Kafka | `nova_behavior_logs`、`nova_user_tag_events` | Flink 实时作业输入 |
| Flink Stream 粗排/召回 | `flink-pearson-cf`、`flink-tag-recall` | 实时计算协同过滤召回和标签召回 |
| Kafka/Redis 推荐结果 | `nova_recall_cf`、`nova_recall_tag`、`recall:*` | 保存召回结果 |
| 滚动窗口训练触发 | `flink-train-trigger` | 聚合新增行为并生成增量训练任务 |
| Python 模型增量微调 | `models/train_worker.py` | 消费 `task:todo` 执行微调 |
| Hive 历史日志 | `shell/ods_behavior_logs_csv_daily_import.sh` | 从 MySQL 导入 Hive ODS |
| Flink Batch 特征计算 | `flink-hive-mmoe-features` | 生成用户、视频、训练样本特征 |
| Python 全量训练 | `models/full_train_worker.py` | 消费 `task:full:todo` 执行全量训练 |
| ES 搜索 | 后端 ES 配置与搜索功能 | 支撑前端搜索检索 |

## 八、一句话总结

本次修改把推荐系统从“后端查询 + 模型服务排序”的静态流程，扩展成了“后端产生日志、Kafka 承接事件、Flink 实时召回与训练触发、Redis 缓存结果、Python 模型增量/全量训练”的完整实时计算与机器学习闭环。
