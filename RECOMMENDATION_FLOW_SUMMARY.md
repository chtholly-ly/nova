# 视频推荐流程总结

## 流程图

![推荐整体流程](docs/images/recommendation-overall-flow.svg)

![召回流程](docs/images/recall-flow.svg)

![粗排流程](docs/images/coarse-rank-flow.svg)

![精排流程](docs/images/fine-rank-flow.svg)

![增量微调流程](docs/images/incremental-finetune-flow.svg)

![重排流程](docs/images/rerank-flow.svg)

本项目的视频推荐流程采用多阶段推荐架构，整体流程为：

```text
用户行为 / 用户画像 / 视频信息
        |
        v
Flink 实时召回
        |
        v
MMoE 粗排
        |
        v
KuaiRand 精排
        |
        v
多样性重排
        |
        v
Redis 缓存推荐结果
        |
        v
后端返回推荐视频流
```

## 1. 召回阶段

召回阶段的目标是从视频库中快速筛选出一批候选视频，减少后续排序模型的计算量。

当前项目主要包含两类 Flink 实时召回：

- 基于 Flink 的协同过滤召回
- 基于 Flink 的知识推荐召回

### 1.1 协同过滤召回

协同过滤召回由 `flink-pearson-cf` 实现。该作业监听 `behavior_logs` 表中的用户行为变化，将播放、点赞、收藏、评论、分享等行为转成隐式评分，并维护用户对视频的兴趣向量。

作业基于共同观看或共同交互的视频计算用户之间的 Pearson 相似度，再根据相似用户喜欢、当前用户未看过的视频生成候选结果。

主要输出：

```text
Redis: recall:cf:user:{userId}
Kafka: nova_recall_cf
```

其中 Redis Sorted Set 的 member 是 `videoId`，score 是协同过滤召回分数。

### 1.2 知识推荐召回

知识推荐召回由 `flink-tag-recall` 实现。该作业监听 `users.interest_tags` 的变化，并周期性读取公开视频候选池，根据用户兴趣标签与视频分类、视频标签进行匹配。

召回分数综合考虑：

- 用户兴趣标签匹配度
- 视频分类匹配度
- 视频标签匹配度
- 视频热度
- 视频新鲜度

主要输出：

```text
Redis: recall:tag:user:{userId}
Kafka: nova_recall_tag
```

其中 Redis Sorted Set 的 member 是 `videoId`，score 是知识推荐召回分数。

### 1.3 召回结果合并

后端推荐服务会读取多个召回 Redis key，并合并候选视频：

```text
recall:{userId}
recall:tag:user:{userId}
recall:cf:user:{userId}
```

合并时相同视频的分数会叠加，并过滤掉不存在或不可公开的视频。当前召回阶段最多保留 100 个候选视频进入粗排。

对应代码：

```text
RecommendationPipelineService.recallCandidates()
```

## 2. 粗排阶段

粗排阶段的目标是对召回候选集进行初步排序和过滤，保留更可能被用户感兴趣的视频。

当前项目使用 MMoE 模型作为粗排模型。MMoE 适合多任务推荐场景，可以同时学习多个用户行为目标，例如点击、播放、点赞、收藏等。模型通过多个专家网络和门控网络，为不同任务分配不同专家权重，从而缓解多任务之间的冲突。

后端通过模型服务接口调用粗排：

```text
POST /rank/mmoe
```

当前粗排阶段最多保留 50 个候选视频，并写入 Redis：

```text
rank:coarse:{userId}
```

对应代码：

```text
RecommendationModelClient.coarseRank()
models/model_service.py
```

## 3. 精排阶段

精排阶段的目标是对粗排后的候选视频进行更细粒度的兴趣预测。

当前项目使用 KuaiRand 相关模型作为精排模型。精排阶段会在粗排结果基础上进一步建模用户、视频和行为特征，输出更准确的排序分数。

后端通过模型服务接口调用精排：

```text
POST /rank/kuairand
```

当前精排阶段最多保留 20 个候选视频，并写入 Redis：

```text
rank:fine:{userId}
```

对应代码：

```text
RecommendationModelClient.fineRank()
models/model_service.py
```

## 4. 重排阶段

重排阶段的目标是在精排结果基础上优化最终展示列表，使结果不只按模型分数排序，也兼顾内容多样性。

当前项目的重排算法主要是多样性重排：

```text
输入：精排后的候选列表
输出：最终推荐列表
```

重排规则如下：

- 按精排结果顺序遍历候选视频
- 同一分类最多保留 4 个视频
- 同一作者最多保留 3 个视频
- 满足限制的视频优先进入最终列表
- 如果多样性过滤后数量不足，再从精排列表中按原顺序补齐
- 最终最多返回 20 个视频

这个策略可以避免推荐列表被同一分类或同一作者过度占据，同时保留精排模型的主排序结果。

对应代码：

```text
RecommendationPipelineService.diversify()
```

最终结果写入 Redis：

```text
rec:{userId}
```

推荐结果缓存时间为 30 分钟。

## 5. 模型训练策略

项目中的模型训练分为两类：

- 定期全量训练
- 用户行为触发的增量训练

### 5.1 定期全量训练

定期全量训练用于基于历史累计数据重新训练模型，使模型学习较完整的数据分布和长期兴趣变化。

相关训练代码主要在：

```text
models/MMoE
models/KuaiRand-27K
```

### 5.2 行为触发增量训练

增量训练由 `flink-train-trigger` 触发。该 Flink 作业监听 `behavior_logs` 表，当用户行为日志累计到指定批次后，生成增量训练任务。

任务会写入：

```text
Redis: task:todo
Kafka: nova_train_tasks
```

Python 训练 worker 监听 Redis 队列，消费训练任务，模拟加载新增行为、构建 MMoE 和 KuaiRand 特征表，并执行增量微调流程。训练完成后将结果写入：

```text
Redis: task:done
```

对应代码：

```text
flink-train-trigger
models/train_worker.py
```

## 6. 流程总结

一句话概括：

> 本项目推荐链路采用“Flink 召回、MMoE 粗排、KuaiRand 精排、多样性重排”的多阶段架构。召回阶段通过 Flink 协同过滤和 Flink 知识推荐生成候选视频；粗排阶段使用 MMoE 对候选集进行初步筛选；精排阶段使用 KuaiRand 模型进一步计算兴趣分数；重排阶段通过分类和作者去重控制提升推荐多样性；模型训练则结合定期全量训练和用户行为触发的增量训练。
