# 实时召回链路口播

## 1. 过渡介绍

接下来我们来看推荐系统里的实时召回链路。

前面用户在前端产生曝光、点击、点赞、收藏、评论等行为后，后端会先把行为写入 MySQL 的 `behavior_logs` 表，同时把同一份行为日志发送到 Kafka 的 `nova_behavior_logs` topic。

在这个基础上，我们实现了两条 Flink 实时召回链路：

第一条是 Pearson 协同过滤召回，对应模块是 `flink-pearson-cf`。

第二条是用户兴趣标签召回，对应模块是 `flink-tag-recall`。

这两条链路都会实时消费 Kafka，计算出候选视频，然后分别写入 Kafka 和 Redis：

```text
nova_behavior_logs -> flink-pearson-cf -> nova_recall_cf  -> recall:cf:user:{userId}
nova_behavior_logs / nova_user_tag_events -> flink-tag-recall -> nova_recall_tag -> recall:tag:user:{userId}
```

后端推荐接口会合并 Redis 里的协同过滤召回和标签召回结果，再交给后面的 MMoE 粗排、KuaiRand 精排和多样性打散，最后生成用户真正看到的推荐视频流。

## 2. Pearson 协同过滤召回

我们先看 Pearson 协同过滤召回。

这个任务的入口类是：

```text
com.example.nova.flink.cf.PearsonCollaborativeFilteringJob
```

这条链路的核心思想是：如果两个用户看过相同的视频，并且他们对这些视频的行为强度比较接近，就认为这两个用户兴趣相似。然后把相似用户看过、当前用户还没有看过的视频推荐给当前用户。

代码里第一步是 Kafka Source。

Flink 使用 `KafkaSource` 消费 `nova_behavior_logs`。这个 topic 里的数据来自后端，每条消息都是 Debezium 风格的 JSON，里面有 `op` 和 `after` 字段，`after` 中保存了用户 id、视频 id、点击、点赞、播放时长等行为特征。

第二步是 map 算子。

`PearsonRecallFunction` 会把一条行为日志解析成内部的 `BehaviorEvent`，并把点击、点赞、收藏、评论、播放时长这些行为转换成一个隐式评分。例如点赞、收藏的权重会比普通曝光更高，负反馈会降低评分。

第三步是维护状态。

这个 demo 版本在算子内维护两个 Map：

```text
user -> video -> score
video -> users
```

第一个 Map 表示用户兴趣向量，也就是每个用户对哪些视频有过多强的行为。

第二个 Map 是视频到用户的倒排索引，用来快速找到看过同一个视频的其他用户。

第四步是 Pearson 相似度计算。

当一个用户产生新行为后，Flink 会找到和他看过共同视频的用户，然后计算 Pearson 相关系数。这里要求至少有两个共同视频，否则相似度不稳定，会直接返回 0。

第五步是生成候选视频。

Flink 会遍历相似用户看过的视频，过滤掉当前用户已经看过的视频，然后用：

```text
相似度 * 相似用户对视频的评分
```

累加成候选视频的召回分数。最后取 TopN，生成协同过滤召回结果。

第六步是输出。

如果当前数据还不足以形成召回结果，map 会返回空，filter 算子会过滤掉。

如果成功生成结果，Flink 会把结果写入：

```text
Kafka: nova_recall_cf
Redis: recall:cf:user:{userId}
```

Redis 使用 Sorted Set 保存，member 是视频 id，score 是协同过滤召回分数。

这里需要注意，协同过滤不是用户点一下就一定有结果。它需要多个用户之间存在共同观看视频，并且共同视频数量至少达到 Pearson 计算要求。所以 demo 时如果 `nova_recall_cf` 暂时没有数据，通常是因为用户行为太少，还没有形成相似用户关系。

## 3. 用户兴趣标签召回

接下来是用户兴趣标签召回。

这个任务的入口类是：

```text
com.example.nova.flink.tag.UserInterestTagRecallJob
```

标签召回和协同过滤不同，它不依赖用户之间的共同观看关系，而是依赖用户兴趣标签和视频标签之间的匹配。

代码里第一步同样是 Kafka Source。

不过标签召回会同时消费两个 topic：

```text
nova_behavior_logs
nova_user_tag_events
```

`nova_behavior_logs` 用来接收用户实时行为。用户看了某个视频，这个视频的分类和标签可以反过来补充用户兴趣。

`nova_user_tag_events` 用来接收用户主动修改兴趣标签的事件。这样用户刚刚修改兴趣标签后，不需要等离线任务，Flink 就可以立刻刷新他的标签召回结果。

第二步是 map 算子。

`TagRecallFunction` 会把不同来源的消息统一转换成 `UserInterestEvent`。不管输入是行为日志，还是用户兴趣标签变更事件，后续都只关心三个东西：

```text
用户是谁
用户当前有哪些兴趣标签
本次触发召回的来源是什么
```

第三步是维表和候选池。

Flink 会定时从 MySQL 读取用户兴趣标签和公开视频信息。

用户维表用于把用户 id 转成 user_code，并拿到用户的 `interest_tags`。

视频候选池会读取 `videos` 表中已发布的视频，包括视频标题、分类、标签、播放量、点赞数、评论数和发布时间。

这里不是每条消息都查库，而是通过 `user-refresh-ms` 和 `video-refresh-ms` 做本地缓存刷新，降低实时链路对 MySQL 的压力。

第四步是标签召回打分。

对每个公开视频，Flink 会计算它和用户兴趣标签之间的交集。如果没有匹配标签，分数就是 0，不进入召回。

如果匹配成功，最终分数由三部分组成：

```text
标签匹配分 + 视频热度分 + 新鲜度分
```

标签匹配越多，分数越高。

视频播放量、点赞数、评论数越高，热度分越高。

视频越新，新鲜度分越高。

最后按分数倒序排序，取 TopN 作为标签召回结果。

第五步是输出。

标签召回结果会写入：

```text
Kafka: nova_recall_tag
Redis: recall:tag:user:{userId}
```

Redis 同样使用 Sorted Set 保存，member 是视频 id，score 是标签召回分数。

## 4. 两条召回链路的区别

这两条召回链路解决的是不同问题。

协同过滤召回更偏向“和我相似的人喜欢什么”。它依赖用户之间的共同历史行为，优点是可以发现标签之外的兴趣，但缺点是冷启动阶段比较难出结果。

标签召回更偏向“我的兴趣标签匹配哪些内容”。它对新用户、新视频更友好，只要用户有兴趣标签，视频有分类或标签，就可以比较快地产生召回结果。

所以系统不会只依赖其中一种召回，而是同时保留两条链路。后端会把：

```text
recall:cf:user:{userId}
recall:tag:user:{userId}
```

合并成统一候选集，再进入模型打分阶段。

## 5. 演示顺序

演示时可以按这个顺序讲：

第一步，打开 Kafka，可以看到后端实时行为日志写入 `nova_behavior_logs`。

第二步，启动 Pearson 协同过滤 Flink 任务。任务会消费行为日志，维护用户行为向量，计算相似用户，并把结果写入 `nova_recall_cf` 和 Redis。

第三步，启动标签召回 Flink 任务。任务会消费行为日志和用户标签事件，读取 MySQL 中的视频候选池，计算标签匹配分，并把结果写入 `nova_recall_tag` 和 Redis。

第四步，在前端模拟用户浏览、点赞、收藏视频，或者修改兴趣标签。

第五步，回到 Kafka，可以看到召回 topic 中开始出现召回结果；再查看 Redis，可以看到：

```text
recall:cf:user:{userId}
recall:tag:user:{userId}
```

第六步，前端进入推荐页时，后端会先读取 Redis 中已有的推荐结果。如果没有最终推荐缓存，就会合并召回候选，调用模型服务进行粗排和精排，最后生成 `rec:{userId}`。

这部分体现的是：Flink 不只是做离线计算，而是在实时推荐中承担了持续消费行为、维护用户状态、生成召回候选和写入缓存的工作。

## 6. 演示参数

Pearson 协同过滤召回调试时可以使用：

```text
--kafka-bootstrap node1.itcast.cn:9092 --behavior-topic nova_behavior_logs --kafka-group-id nova-pearson-cf-debug --kafka-startup-mode earliest --kafka-topic nova_recall_cf --mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --redis-host 192.168.88.1 --redis-port 6379 --top-n 20 --max-neighbors 50 --parallelism 1
```

标签召回调试时可以使用：

```text
--kafka-bootstrap node1.itcast.cn:9092 --behavior-topic nova_behavior_logs --tag-topic nova_user_tag_events --kafka-group-id nova-tag-recall-debug --kafka-startup-mode earliest --kafka-topic nova_recall_tag --mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --redis-host 192.168.88.1 --redis-port 6379 --top-n 20 --parallelism 1
```

正式演示实时效果时，可以把 `earliest` 改成 `latest`，并换回固定消费组。
