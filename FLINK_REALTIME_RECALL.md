# Flink 实时推荐召回链路说明

本文档说明当前项目中的 Flink 实时召回链路，包括用户兴趣标签召回和 Pearson 协同过滤召回两部分。

## 整体链路

```text
MySQL 业务数据
  users / videos / behavior_logs
        |
        | Flink CDC 监听 binlog
        v
Flink 实时召回计算
  1. 用户兴趣标签召回
  2. Pearson 协同过滤召回
        |
        | 输出推荐候选
        v
Redis + Kafka
  Redis 给后端实时读取
  Kafka 给可视化工具展示
        |
        v
后续模型打分排序
  取 TopN 返回给用户
```

当前实现的是推荐系统中的召回层。召回层负责快速找出用户可能感兴趣的视频候选集，后续可以再接入模型打分层，对多个召回源的候选视频进行统一排序。

## 模块目录

```text
flink-tag-recall
  用户兴趣标签召回作业

flink-pearson-cf
  Pearson 协同过滤召回作业
```

两个作业均已适配当前 Flink 环境：

```text
Flink 1.15.2
Java 8
Flink CDC MySQL Source
Kafka JSON 字符串输出
Redis 推荐缓存
```

## 用户兴趣标签召回

核心代码：

```text
flink-tag-recall/src/main/java/com/example/nova/flink/tag/UserInterestTagRecallJob.java
```

### 处理流程

```text
Flink CDC 监听 users 表
        |
读取用户 interest_tags 字段
        |
定时通过 JDBC 读取 videos 候选视频池
        |
匹配用户兴趣标签和视频 category/tags
        |
计算标签召回分数
        |
写入 Redis + Kafka
```

### 召回逻辑

用户资料中保存了兴趣标签，例如：

```text
游戏 | 音乐 | 生活
```

视频表中包含分类和标签，例如：

```text
category = 音乐
tags = ["音乐", "livehouse", "生活"]
```

Flink 会计算用户兴趣标签与视频分类、视频标签的重合度。重合越多，召回分数越高。

### 打分方式

标签召回分数由三部分组成：

```text
score = 标签匹配分 + 热度分 + 新鲜度分
```

其中：

```text
标签匹配分：用户兴趣标签与视频标签/分类的匹配程度
热度分：视频播放、点赞、评论等热度数据
新鲜度分：越新发布的视频有一定加权
```

### 输出结果

Kafka topic：

```text
nova_recall_tag
```

Redis key：

```text
recall:tag:user:{userId}
recall:tag:detail:{userId}:{videoId}
recall:tag:last:{userId}
```

该链路解决的问题是：用户修改兴趣标签后，推荐候选可以实时更新。

## Pearson 协同过滤召回

核心代码：

```text
flink-pearson-cf/src/main/java/com/example/nova/flink/cf/PearsonCollaborativeFilteringJob.java
```

### 处理流程

```text
Flink CDC 监听 behavior_logs 表
        |
读取 user_id / video_id / 行为类型
        |
将行为转换为隐式兴趣分
        |
维护用户-视频评分矩阵
        |
计算用户之间 Pearson 相似度
        |
找相似用户喜欢、当前用户未看过的视频
        |
写入 Redis + Kafka
```

### 行为打分

用户行为会被转换为隐式反馈分数。示例：

```text
exposure   曝光       低分
play/watch 播放/观看   中分
like       点赞       高分
collect    收藏       更高分
share      分享       高分
comment    评论       高分
hate       不感兴趣   负向扣分
```

曝光行为只表示用户看到了内容，不一定代表喜欢，因此权重较低。点赞、收藏、评论、分享等主动行为权重更高。

### Pearson 相似度

Pearson 协同过滤的核心思想是：

```text
如果两个用户对相同视频的行为偏好趋势相似，
那么这两个用户可以认为是相似用户。
```

例如：

```text
用户 A 喜欢视频 1、视频 2
用户 B 也喜欢视频 1、视频 2，并且还喜欢视频 3

则视频 3 可以作为用户 A 的协同过滤召回候选。
```

当前作业会在内存中维护用户-视频偏好矩阵，并基于共同互动过的视频计算 Pearson 相似度。

### 输出结果

Kafka topic：

```text
nova_recall_cf
```

Redis key：

```text
recall:cf:user:{userId}
recall:cf:detail:{userId}:{videoId}
recall:cf:last:{userId}
```

该链路解决的问题是：根据相似用户的实时行为，发现用户可能感兴趣的新视频。

## Redis Key 结构说明

Flink 写入 Redis 时，每个召回源都会写三类 key：

```text
user
detail
last
```

以标签召回为例：

```text
recall:tag:user:{userId}
recall:tag:detail:{userId}:{videoId}
recall:tag:last:{userId}
```

以协同过滤召回为例：

```text
recall:cf:user:{userId}
recall:cf:detail:{userId}:{videoId}
recall:cf:last:{userId}
```

### user

`user` key 是每个用户的推荐候选排序集合。

示例：

```text
recall:tag:user:u10001
recall:cf:user:u10001
```

数据结构：

```text
Sorted Set
```

含义：

```text
member = videoId / videoCode
score  = 召回分数
```

它适合后端推荐接口读取 TopN：

```text
从 recall:tag:user:u10001 取标签召回候选
从 recall:cf:user:u10001 取协同过滤候选
合并去重
交给模型打分排序
```

也就是说，`user` 是真正给推荐服务快速读取的主索引。

### detail

`detail` key 保存某个用户下某个视频的召回详情。

示例：

```text
recall:tag:detail:u10001:v1002
recall:cf:detail:u10001:v1002
```

数据结构：

```text
String JSON
```

标签召回的 detail 里通常包含：

```json
{
  "videoId": "v1002",
  "title": "Local demo video",
  "reason": "matched tags [tech]",
  "score": 35.28,
  "matchedTags": ["tech"]
}
```

协同过滤的 detail 里通常包含：

```json
{
  "videoId": "v1002",
  "score": 4.25,
  "neighborCount": 3,
  "bestSimilarity": 0.91
}
```

它适合做解释、调试和可视化：

```text
这个视频为什么被召回？
匹配了哪些标签？
协同过滤里有多少相似用户贡献？
最高相似度是多少？
```

也就是说，`detail` 是推荐候选的解释信息。

### last

`last` key 保存某个用户最近一次完整召回结果。

示例：

```text
recall:tag:last:u10001
recall:cf:last:u10001
```

数据结构：

```text
String JSON
```

它保存的是整批推荐结果，例如：

```json
{
  "type": "tag_recall",
  "userId": "u10001",
  "tags": ["tech", "music"],
  "topN": 20,
  "generatedAt": "2026-05-21T09:00:00Z",
  "items": [
    {
      "videoId": "v1002",
      "score": 35.28
    }
  ]
}
```

它适合做：

```text
展示最近一次召回批次
排查 Flink 是否已经为某个用户生成过推荐
给可视化页面直接看完整 JSON
```

也就是说，`last` 是最近一次召回快照。

### 三者关系

三类 key 的关系可以理解为：

```text
user   = 排序索引，负责快速取 TopN
detail = 单条解释，负责说明某个视频为什么被召回
last   = 批次快照，负责查看最近一次完整召回结果
```

一次 Flink 召回计算完成后，会同时写入这三类数据：

```text
一次召回结果
        |
        |-- 写 user sorted set
        |     用于快速按 score 取 TopN
        |
        |-- 写 detail JSON
        |     用于查看每个视频的召回原因
        |
        `-- 写 last JSON
              用于保存最近一次完整结果
```

后端线上推荐接口通常主要读：

```text
recall:tag:user:{userId}
recall:cf:user:{userId}
```

调试、可视化、解释推荐时再读：

```text
recall:tag:detail:{userId}:{videoId}
recall:cf:detail:{userId}:{videoId}
recall:tag:last:{userId}
recall:cf:last:{userId}
```

## ID 与 Code 映射

当前 `behavior_logs` 表中存储的是数据库数字 ID：

```text
user_id
video_id
```

但前端和后端业务接口主要使用业务 code：

```text
user_code，例如 u10001
video_code，例如 v1001
```

因此协同过滤作业中会读取 `users` 和 `videos` 表，将数字 ID 转换为业务 code：

```text
behavior_logs.user_id / behavior_logs.video_id
        |
查询 users / videos 映射
        |
转换为 user_code / video_code
        |
写入 Redis / Kafka
```

这样后续后端推荐接口可以继续基于 `video_code` 查询视频，不会破坏现有前端和接口逻辑。

## Flink 作业提交参数

### 用户兴趣标签召回

Jar：

```text
flink-tag-recall/target/flink-tag-recall-0.0.1-SNAPSHOT.jar
```

Entry Class：

```text
com.example.nova.flink.tag.UserInterestTagRecallJob
```

Program Arguments：

```text
--mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --user-table users --video-table videos --redis-host 192.168.88.1 --redis-port 6379 --kafka-bootstrap node1.itcast.cn:9092 --kafka-topic nova_recall_tag --top-n 20
```

### Pearson 协同过滤召回

Jar：

```text
flink-pearson-cf/target/flink-pearson-cf-0.0.1-SNAPSHOT.jar
```

Entry Class：

```text
com.example.nova.flink.cf.PearsonCollaborativeFilteringJob
```

Program Arguments：

```text
--mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --behavior-table behavior_logs --user-table users --video-table videos --redis-host 192.168.88.1 --redis-port 6379 --kafka-bootstrap node1.itcast.cn:9092 --kafka-topic nova_recall_cf --top-n 20
```

建议 demo 阶段并行度设置为：

```text
1
```

## Kafka Topic

需要创建两个 topic：

```text
nova_recall_tag
nova_recall_cf
```

如果 Kafka 只有一个 broker，副本数设置为：

```text
1
```

可视化工具中建议 key/value 反序列化选择：

```text
String
```

因为 Flink 写入 Kafka 的 value 是 JSON 字符串。

## MySQL 权限要求

Flink CDC 用户需要具备读取表和读取 binlog 的权限。

示例：

```sql
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_cdc'@'%';
GRANT SELECT ON `flink-video`.* TO 'flink_cdc'@'%';
FLUSH PRIVILEGES;
```

如果 Flink 从本机连接，也可以补充：

```sql
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_cdc'@'localhost';
GRANT SELECT ON `flink-video`.* TO 'flink_cdc'@'localhost';
FLUSH PRIVILEGES;
```

MySQL 还需要开启 binlog，并使用 ROW 格式：

```ini
server-id=1
log-bin=mysql-bin
binlog_format=ROW
binlog_row_image=FULL
```

## 后续模型打分接入

当前 Flink 负责实时召回候选视频，后续可以增加模型打分层：

```text
Redis 读取召回结果
  recall:tag:user:{userId}
  recall:cf:user:{userId}
        |
合并候选视频
        |
调用模型服务打分
        |
按分数排序
        |
返回 TopN 给前端
```

推荐系统可以拆成三层：

```text
召回层：Flink 负责快速找候选
排序层：模型负责精排
服务层：后端负责读取 Redis、调用模型、返回视频
```

后续模型服务可以先实现为 HTTP 服务，输入：

```json
{
  "userId": "u10001",
  "candidateVideoIds": ["v1001", "v1002", "v1003"]
}
```

输出：

```json
{
  "rankedVideoIds": ["v1002", "v1001", "v1003"]
}
```

这样可以先用规则模型跑通链路，再逐步替换为机器学习模型。
