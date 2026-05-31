# 实时推理链路口播

## 1. 过渡介绍

接下来我们讲实时推理链路。

前面的实时召回链路已经把候选视频写入了 Redis 和 Kafka。实时推理链路的作用，是在用户产生新行为后，立刻对一批候选视频进行 MMoE 模型打分，让推荐结果可以更快响应用户最新兴趣。

本系统的实时推理主链路是：

```text
后端行为触发
  -> Kafka: nova_mmoe_predict_requests
  -> Flink 实时推理任务
  -> MySQL 特征表 mmoe_interactions_1000
  -> Python MMoE 模型服务 /predict/mmoe
  -> Kafka: nova_mmoe_predict_scores
  -> Redis: mmoe:predict:user:{mmoeUserId}
```

也就是说，Flink 负责消费请求、构造预测样本和写出结果；Python 负责真正执行 MMoE 模型前向推理。

## 2. Flink 代码讲解

实时推理的 Flink 入口类是：

```text
com.example.nova.flink.mmoe.MmoeRealtimePredictJob
```

第一步是 Kafka Source。

Flink 从 `nova_mmoe_predict_requests` 读取预测请求。这个 topic 由后端写入。用户点击、点赞、收藏视频后，后端会准备一批候选 `pid`，并写成一条预测请求。

请求里主要包含：

```text
eventId
triggerUserId
mmoeUserId
triggerVideoId
behaviorType
mmoePids
```

其中 `mmoePids` 就是需要实时打分的候选视频列表。

第二步是 flatMap 算子。

这里使用 `PredictRequestScorer`，因为一条请求里可能有多个候选视频。Flink 会把一条请求展开成多条打分结果。

在 `flatMap` 里，代码先解析 Kafka 中的 JSON 请求，然后遍历每个候选 `pid`。

第三步是构造预测样本。

Flink 会根据候选 `pid` 查询 MySQL 表：

```text
mmoe_interactions_1000
```

这张表在当前系统里作为在线特征表使用。因为我们的系统本身视频数量不多，所以这里用 MMoE 训练集中的样本特征来模拟线上特征。Flink 会读取作者、分类、播放时长、时段、性别、年龄、价格、城市等字段，并组装成模型需要的输入格式。

这里要注意，实时推理不能使用未来真实标签。所以代码在 `toModelRow` 中会把 `click`、`cvm_like` 这类 label 字段置为 0，只保留历史特征和内容特征。

第四步是调用 Python 模型服务。

Flink 会把样本组成 JSON，通过 HTTP 调用：

```text
POST /predict/mmoe
```

Python 服务地址通过参数 `model-score-url` 传入，例如：

```text
http://192.168.88.1:18080/predict/mmoe
```

Python 侧会加载当前 MMoE checkpoint，对这些样本执行前向推理，返回每个候选视频的：

```text
clickScore
likeScore
finalScore
```

第五步是排序和输出。

Flink 收到 Python 返回的分数后，会按 `finalScore` 倒序排序，然后给每个视频生成 rank。

最终结果会写到两个地方：

```text
Kafka: nova_mmoe_predict_scores
Redis: mmoe:predict:user:{mmoeUserId}
```

Kafka 用于观察实时推理结果流。Redis 使用 Sorted Set 保存每个用户的实时打分结果，member 是 pid，score 是模型最终分。

## 3. Python 模型服务讲解

实时推理对应的 Python 服务是：

```text
models/model_service.py
```

这个服务提供了几个接口：

```text
POST /rank/mmoe
POST /rank/kuairand
POST /rank/pipeline
POST /predict/mmoe
```

其中前面三个接口主要给后端推荐页使用，负责粗排、精排和完整 pipeline 排序。

实时推理重点使用的是：

```text
POST /predict/mmoe
```

Flink 已经把候选视频和特征行准备好了，所以 Python 这边不再查 MySQL，而是直接读取请求里的 `samples`。

代码会调用：

```text
predict_mmoe_rows(samples)
```

这个函数会加载当前 MMoE 模型、encoder、scaler 等训练产物，把样本转换成模型输入张量，然后执行前向推理，输出点击分、点赞分和最终融合分。

如果模型经过增量训练产生了新的 checkpoint，后续推理也会基于更新后的模型权重进行打分。

## 4. Redis Worker 备选链路

项目里还保留了一个备选的实时推理 worker：

```text
models/mmoe_score_worker.py
```

这个 worker 对应另一种接法：

```text
Flink 构造样本
  -> Redis: mmoe:predict:todo
  -> Python worker BLPOP 监听
  -> Python MMoE 打分
  -> Kafka: nova_mmoe_predict_scores
  -> Redis: mmoe:predict:user:{mmoeUserId}
```

也就是说，主链路是 Flink 直接通过 HTTP 调 Python；备选链路是 Flink 把任务写到 Redis，Python 通过 `BLPOP` 监听 Redis 后再打分。

当前演示实时推理时，建议使用主链路，也就是启动 `model_service.py`，然后提交 `MmoeRealtimePredictJob`。

## 5. 演示顺序

演示时可以按这个顺序操作：

第一步，启动 Python 模型服务：

```powershell
python models\model_service.py --host 0.0.0.0 --port 18080
```

启动后终端会显示：

```text
nova model service listening on http://0.0.0.0:18080
```

第二步，在 Flink Web UI 提交实时推理任务，入口类填写：

```text
com.example.nova.flink.mmoe.MmoeRealtimePredictJob
```

第三步，填写 Program Arguments：

```text
--kafka-bootstrap node1.itcast.cn:9092 --request-topic nova_mmoe_predict_requests --score-topic nova_mmoe_predict_scores --kafka-group-id nova-mmoe-realtime-predict-debug --kafka-startup-mode earliest --mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user root --mysql-password Kishi...015 --mysql-database flink-video --mysql-feature-table mmoe_interactions_1000 --redis-host 192.168.88.1 --redis-port 6379 --model-score-url http://192.168.88.1:18080/predict/mmoe --model-timeout-ms 5000 --parallelism 1
```

第四步，在前端模拟用户点击、点赞、收藏视频，后端会向 `nova_mmoe_predict_requests` 写入预测请求。

第五步，打开 Kafka，可以看到：

```text
nova_mmoe_predict_requests
nova_mmoe_predict_scores
```

其中 request topic 是模型推理请求，score topic 是模型推理结果。

第六步，查看 Redis：

```text
mmoe:predict:user:{mmoeUserId}
```

这里保存的是该用户最近一次实时推理后的候选视频分数。

## 6. 讲解总结

这条实时推理链路的重点是把模型从离线训练结果变成在线服务能力。

后端负责产生推理请求，Kafka 负责承接实时消息，Flink 负责实时消费和特征组装，Python 负责 MMoE 模型前向推理，Kafka 和 Redis 负责保存推理结果。

相比直接在后端里写打分逻辑，这样的设计更贴近大数据实时推荐系统：业务系统、流计算系统和模型服务是解耦的。Flink 只处理实时数据流和样本构造，Python 专注模型推理，后端只需要读取最终结果并展示给用户。

如果模型后续通过增量训练更新了 checkpoint，实时推理链路也可以继续使用新的模型结果，从而让推荐系统形成“用户行为 -> 实时计算 -> 模型训练 -> 实时推理 -> 推荐反馈”的闭环。
