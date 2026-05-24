# Flink 实时召回流程详解

本文档详细说明项目中两个 Flink 实时召回作业的处理流程：

```text
1. 用户兴趣标签召回 flink-tag-recall
2. Pearson 协同过滤召回 flink-pearson-cf
```

这两个作业都属于推荐系统中的召回层，目标不是直接给出最终推荐排序，而是实时找出一批候选视频，再交给后续模型服务打分排序。

## 总体设计

推荐链路可以分成三层：

```text
召回层：Flink 实时计算候选视频
排序层：模型服务对候选视频打分
服务层：后端读取 Redis、调用模型、返回前端
```

当前两个 Flink 作业负责第一层：

```text
MySQL 数据变化
        |
        | Flink CDC 监听 binlog
        v
实时召回计算
        |
        | 写入 Redis
        | 写入 Kafka
        v
后端 / 可视化工具消费
```

Redis 用于后端实时读取推荐候选，Kafka 用于可视化展示和调试。

## 作业一：用户兴趣标签召回

模块目录：

```text
flink-tag-recall
```

核心代码：

```text
flink-tag-recall/src/main/java/com/example/nova/flink/tag/UserInterestTagRecallJob.java
```

### 1. 读取的数据

该作业主要读取两类数据。

第一类是 `users` 表，通过 Flink CDC 实时监听：

```text
users
```

重点字段：

```text
user_code
interest_tags
```

第二类是 `videos` 表，通过 JDBC 定时刷新候选视频池：

```text
videos
```

重点字段：

```text
video_code
title
category
tags
visible_status
views_count
likes_count
comments_count
created_at
```

### 2. 为什么监听 users 表

用户在个人资料中选择感兴趣分类后，会保存到：

```text
users.interest_tags
```

例如：

```text
music|tech|life
```

当这个字段发生变化时，MySQL 会产生 binlog，Flink CDC 会实时捕获这条变化。

因此该作业的实时触发点是：

```text
用户兴趣标签变化
```

### 3. 提取的用户特征

从 CDC 事件中提取：

```text
user_code      用户业务 ID
interest_tags  用户兴趣标签
```

代码中会把 `interest_tags` 按 `|` 拆分成标签列表：

```text
music|tech|life
        |
        v
["music", "tech", "life"]
```

如果用户没有兴趣标签，当前作业不会生成推荐结果。

### 4. 提取的视频特征

从 `videos` 表中提取候选视频：

```text
video_code       视频业务 ID
title            视频标题
category         视频分类
tags             视频标签
visible_status   是否私密
views_count      播放数
likes_count      点赞数
comments_count   评论数
created_at       发布时间
```

其中 `visible_status = 1` 的视频会被认为是私密视频，不进入公开推荐候选。

视频标签来源包括：

```text
videos.category
videos.tags
```

### 5. 计算逻辑

每当用户兴趣标签发生变化，Flink 会执行一次标签召回计算。

计算过程：

```text
用户兴趣标签
        |
        | 和每个公开视频的 category/tags 做匹配
        v
得到匹配标签 matchedTags
        |
        | 计算召回分数
        v
取 TopN 视频
```

匹配示例：

```text
用户兴趣：["music", "life"]

视频 A:
category = music
tags = ["music", "livehouse"]

匹配结果:
matchedTags = ["music"]
```

### 6. 打分公式

当前标签召回的分数由三部分组成：

```text
score = 标签匹配分 + 热度分 + 新鲜度分
```

标签匹配分：

```text
matchedTags 数量越多，分数越高
```

热度分：

```text
views_count
likes_count
comments_count
```

播放、点赞、评论越高，视频热度越高。

新鲜度分：

```text
created_at 越新，额外加权越高
```

这样可以避免推荐结果完全被老热视频占据。

### 7. 输出到 Redis

标签召回会写三类 Redis key。

排序集合：

```text
recall:tag:user:{userId}
```

类型：

```text
Sorted Set
```

含义：

```text
member = videoCode
score  = 标签召回分数
```

单条详情：

```text
recall:tag:detail:{userId}:{videoId}
```

保存该视频为什么被标签召回，例如：

```json
{
  "videoId": "v1002",
  "title": "Local demo video",
  "reason": "matched tags [tech]",
  "score": 35.28,
  "matchedTags": ["tech"]
}
```

最近一次完整结果：

```text
recall:tag:last:{userId}
```

保存最近一次标签召回的完整 JSON。

### 8. 输出到 Kafka

Kafka topic：

```text
nova_recall_tag
```

Kafka 中写入的是 JSON 字符串，方便可视化工具查看。

示例结构：

```json
{
  "type": "tag_recall",
  "userId": "u10001",
  "tags": ["music", "tech"],
  "topN": 20,
  "generatedAt": "2026-05-21T09:00:00Z",
  "items": [
    {
      "videoId": "v1002",
      "score": 35.28,
      "matchedTags": ["tech"]
    }
  ]
}
```

### 9. 这条链路实时体现在哪里

```text
用户修改兴趣标签
        |
users.interest_tags 变化
        |
Flink CDC 捕获变化
        |
重新匹配 videos 候选池
        |
更新 Redis / Kafka
```

后端下一次请求推荐时，就可以读到新的标签召回结果。

## 作业二：Pearson 协同过滤召回

模块目录：

```text
flink-pearson-cf
```

核心代码：

```text
flink-pearson-cf/src/main/java/com/example/nova/flink/cf/PearsonCollaborativeFilteringJob.java
```

### 1. 读取的数据

该作业主要读取三类数据。

第一类是行为日志表，通过 Flink CDC 实时监听：

```text
behavior_logs
```

重点字段：

```text
user_id
video_id
behavior_type
is_click
is_like
collect
comment
follow
forward
hate
watch_time
duration
play_time_ms
duration_ms
```

第二类是用户表，通过 JDBC 定时读取 ID 映射：

```text
users
```

重点字段：

```text
id
user_code
```

第三类是视频表，通过 JDBC 定时读取 ID 映射：

```text
videos
```

重点字段：

```text
id
video_code
```

### 2. 为什么监听 behavior_logs 表

`behavior_logs` 保存用户实时行为，例如：

```text
exposure
play
like
collect
share
comment
hate
```

每当用户产生新行为，后端会写入一条行为日志。Flink CDC 监听到新增日志后，就可以实时更新用户之间的相似度和协同过滤候选。

因此该作业的实时触发点是：

```text
用户产生新的行为日志
```

### 3. 提取的行为特征

从 `behavior_logs` 中提取：

```text
user_id       用户数字 ID
video_id      视频数字 ID
behavior_type 行为类型
watch_time    观看时长
duration      视频时长
```

以及一些行为标记：

```text
is_click
is_like
collect
comment
follow
forward
hate
```

### 4. 行为转分数

协同过滤需要用户对视频的偏好分数。当前项目中没有显式评分，因此使用用户行为构造隐式反馈分。

行为权重大致可以理解为：

```text
exposure   曝光       低分
play       播放       中低分
watch      观看       中分
like       点赞       高分
collect    收藏       更高分
comment    评论       高分
share      分享       高分
hate       不感兴趣   负分
```

代码中会综合这些字段计算一个行为分数：

```text
behaviorScore
```

示例：

```text
只曝光:
score 较低

点赞 + 长观看:
score 较高

点击不感兴趣:
score 降低
```

### 5. ID 转 Code

`behavior_logs` 中存的是数字 ID：

```text
user_id
video_id
```

但前端和后端接口使用的是业务 code：

```text
user_code
video_code
```

所以协同过滤作业会定时读取映射关系：

```text
users.id  -> users.user_code
videos.id -> videos.video_code
```

转换过程：

```text
behavior_logs.user_id = 1
        |
users 表映射
        v
user_code = u10001

behavior_logs.video_id = 2
        |
videos 表映射
        v
video_code = v1002
```

这样写入 Redis / Kafka 的结果可以直接被后端推荐接口使用。

### 6. 用户-视频偏好矩阵

Flink 会在内存中维护两个结构。

第一个是用户看过哪些视频，以及偏好分：

```text
userVideoScores
```

逻辑结构：

```text
userId -> videoId -> score
```

示例：

```text
u10001:
  v1001 -> 3.5
  v1002 -> 5.0

u10002:
  v1001 -> 3.2
  v1002 -> 4.8
  v1003 -> 4.5
```

第二个是每个视频被哪些用户互动过：

```text
videoUsers
```

逻辑结构：

```text
videoId -> userId 集合
```

示例：

```text
v1001:
  u10001
  u10002
```

### 7. Pearson 相似度计算

当某个用户产生新行为后，Flink 会找到和该用户有共同视频行为的其他用户。

例如：

```text
u10001 看过 v1001、v1002
u10002 看过 v1001、v1002、v1003
```

两个用户有共同视频：

```text
v1001
v1002
```

然后基于共同视频的偏好分计算 Pearson 相似度。

Pearson 相似度衡量的是两个用户偏好趋势是否一致：

```text
相似度 > 0 表示偏好趋势相似
相似度 <= 0 表示不相似或趋势相反
```

当前作业只保留正相似度用户作为邻居。

### 8. 生成协同过滤候选

找到相似用户后，Flink 会取相似用户喜欢、当前用户没有互动过的视频作为候选。

示例：

```text
u10001 看过:
  v1001
  v1002

u10002 看过:
  v1001
  v1002
  v1003

u10001 和 u10002 相似
        |
        v
v1003 可以召回给 u10001
```

候选视频分数由相似度和相似用户对视频的偏好分共同决定：

```text
candidateScore += neighborSimilarity * neighborVideoScore
```

相似用户越相似、相似用户越喜欢该视频，候选视频分数越高。

### 9. 输出到 Redis

协同过滤会写三类 Redis key。

排序集合：

```text
recall:cf:user:{userId}
```

类型：

```text
Sorted Set
```

含义：

```text
member = videoCode
score  = 协同过滤召回分数
```

单条详情：

```text
recall:cf:detail:{userId}:{videoId}
```

保存某个视频的协同过滤详情：

```json
{
  "videoId": "v1003",
  "score": 4.25,
  "neighborCount": 3,
  "bestSimilarity": 0.91
}
```

最近一次完整结果：

```text
recall:cf:last:{userId}
```

保存最近一次协同过滤召回的完整 JSON。

### 10. 输出到 Kafka

Kafka topic：

```text
nova_recall_cf
```

Kafka 中写入 JSON 字符串，方便查看用户相似度、候选视频和召回分数。

示例结构：

```json
{
  "type": "pearson_cf_recall",
  "userId": "u10001",
  "triggerVideoId": "v1001",
  "triggerScore": 4.5,
  "neighbors": [
    {
      "userId": "u10002",
      "similarity": 0.91
    }
  ],
  "items": [
    {
      "videoId": "v1003",
      "score": 4.25,
      "neighborCount": 1,
      "bestSimilarity": 0.91
    }
  ]
}
```

### 11. 这条链路实时体现在哪里

```text
用户点赞 / 收藏 / 观看 / 分享
        |
后端写入 behavior_logs
        |
Flink CDC 捕获新增行为
        |
更新用户-视频偏好矩阵
        |
重新计算相似用户和候选视频
        |
更新 Redis / Kafka
```

后端下一次请求推荐时，就可以读取最新的协同过滤候选。

## 两个召回作业的区别

| 对比项 | 用户兴趣标签召回 | Pearson 协同过滤召回 |
| --- | --- | --- |
| 监听表 | users | behavior_logs |
| 触发条件 | 用户兴趣标签变化 | 用户行为日志变化 |
| 主要依据 | 用户选择的兴趣分类 | 用户真实行为 |
| 候选来源 | videos 表公开视频池 | 相似用户互动过的视频 |
| 计算方式 | 标签匹配 + 热度 + 新鲜度 | Pearson 用户相似度 |
| 输出 Redis | recall:tag:* | recall:cf:* |
| 输出 Kafka | nova_recall_tag | nova_recall_cf |
| 适合解决 | 用户显式兴趣推荐 | 用户隐式兴趣推荐 |

## 两个召回作业的联系

两个作业互相独立计算，但后端推荐时可以合并它们的结果：

```text
recall:tag:user:{userId}
        |
        | 合并去重
        v
候选视频池
        ^
        |
recall:cf:user:{userId}
```

合并后交给模型打分：

```text
标签召回候选 + 协同过滤候选
        |
        | 补充特征
        v
模型服务打分
        |
        v
排序后的 TopN 推荐
```

模型可以使用召回来源作为特征：

```text
是否来自标签召回
是否来自协同过滤召回
标签召回分数
协同过滤召回分数
视频热度
视频新鲜度
用户兴趣标签
```

## Redis 中 user、detail、last 的区别

每个召回源都会写三类 Redis key。

### user

```text
recall:tag:user:{userId}
recall:cf:user:{userId}
```

作用：

```text
保存某个用户的推荐候选排序集合
```

类型：

```text
Sorted Set
```

主要给后端推荐接口快速读取 TopN。

### detail

```text
recall:tag:detail:{userId}:{videoId}
recall:cf:detail:{userId}:{videoId}
```

作用：

```text
保存某个候选视频的召回解释信息
```

主要用于调试、可视化和解释推荐原因。

### last

```text
recall:tag:last:{userId}
recall:cf:last:{userId}
```

作用：

```text
保存某个用户最近一次完整召回结果
```

主要用于查看最近一次 Flink 输出的完整 JSON。

三者关系：

```text
user   = 排序索引，方便快速取 TopN
detail = 单条解释，说明某个视频为什么被召回
last   = 批次快照，保存最近一次完整结果
```

## 后续接模型打分

Flink 不直接负责最终排序，而是提前准备候选视频。

后续推荐请求流程：

```text
用户打开推荐页 / 下滑加载下一批
        |
前端请求后端推荐接口
        |
后端读取 recall:tag:user:{userId}
后端读取 recall:cf:user:{userId}
        |
合并候选视频
        |
调用模型服务打分
        |
按模型分数排序
        |
查询 videos 表组装视频详情
        |
返回前端
```

模型输入可以包含：

```text
userId
candidateVideoIds
tagRecallScore
cfRecallScore
videoCategory
videoTags
videoHotScore
userInterestTags
```

模型输出：

```text
videoId
rankScore
```

最终后端返回排序后的 TopN 视频给前端。

## 小结

两个 Flink 作业共同组成实时推荐召回层：

```text
用户兴趣标签召回：
  通过显式兴趣标签找到相关视频

Pearson 协同过滤召回：
  通过用户真实行为找到相似用户喜欢的视频
```

实时性体现在：

```text
用户资料变化 -> 标签召回实时更新
用户行为变化 -> 协同过滤召回实时更新
Redis 缓存更新 -> 后端下一次推荐请求读取最新候选
```

后续只需要在后端读取这两路召回结果，再接入模型打分服务，就可以形成完整的实时推荐链路。
