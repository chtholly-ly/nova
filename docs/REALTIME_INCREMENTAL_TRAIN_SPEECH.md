# 实时增量训练链路口播

接下来我们来看第二条链路，也就是实时增量训练链路。

准离线训练解决的是每天或定时更新模型的问题，而实时增量训练解决的是用户刚刚产生的新行为如何更快反馈到模型中。比如用户刚刚点击、播放、点赞或收藏了某个视频，系统希望这些新行为不要等到第二天全量训练才生效，而是可以通过小批量样本触发一次增量微调。

这条链路可以概括为：

```text
后端写入实时行为
  -> MySQL mmoe_interactions_1000 新增样本
  -> Flink CDC 监听新增行
  -> Flink 实时构造 MMoE sampleLine
  -> Kafka 保存逐条训练样本
  -> Flink 滚动窗口聚合小批量样本
  -> Redis task:todo 触发 Python 增量训练
  -> Python 调用 fine_tune_mmoe_rows 微调 MMoE
  -> Redis task:done 保存训练结果
```

演示时，我们先打开 Kafka 工具，可以看到 `nova_behavior_logs` 中会持续收到后端产生的用户交互数据。后端在用户浏览、播放、点赞、收藏、评论时，会先写入 MySQL 的 `behavior_logs`，同时也会补充一条 MMoE 训练样本到 `mmoe_interactions_1000`。实时训练 Flink 作业监听的就是这张小表的新增数据。

然后我们提交 Flink 实时增量训练任务，入口类是：

```text
com.example.nova.flink.mmoe.MmoeRealtimeFeatureJob
```

这个 Flink 作业是一个 Streaming 作业，不是一次性批处理。它会一直运行，持续监听 MySQL 中的新增样本。

第一步是 MySQL CDC Source。这里使用 `MySqlSource` 监听 `mmoe_interactions_1000`，`startup-mode` 一般设置为 `latest`，表示只消费任务启动之后新产生的数据。这样演示时，我们启动 Flink 后再去模拟用户浏览视频，就能看到新行为被实时捕获。

第二步是 `flatMap` 算子，也就是 `CdcInteractionParser`。它会解析 Debezium CDC JSON，只保留 `op=c` 的新增数据。如果不是新增行，就不会进入后续训练链路。

第三步是 `filter` 算子。它会过滤掉缺少用户 ID、视频 ID、作者 ID、分类 ID，或者播放时长异常的脏样本。这样可以避免脏数据进入 Python 训练阶段。

第四步是 `RichMap` 算子，也就是 `RealtimeFeatureBuilder`。这是 Flink 端最核心的实时特征构造部分。它在 `open` 方法中先从 MySQL 加载一批历史基线数据，用这些历史数据初始化作者、分类、用户三个维度的统计特征。之后每来一条新增行为，就会计算当前的作者平滑 CTR、作者点赞率、分类平滑 CTR、分类点赞率、用户平滑 CTR，并生成 `hour_gender`、`gender_category` 这样的交叉特征。

这里要注意，Flink 不直接训练模型，而是把实时新增行为转换成和全量训练一致的 `sampleLine`。这个 `sampleLine` 使用 `\001` 分隔，字段顺序和 Python 侧的 `SAMPLE_FIELDS` 保持一致，所以 Python 可以直接解析并用于训练。

第五步是 Kafka Sink。Flink 会把每一条实时生成的训练样本写入：

```text
nova_mmoe_train_samples
```

这个 topic 主要用于演示和排查。我们打开 Kafka 工具刷新，就能看到 Flink 实时生成的 sampleLine，证明实时样本已经被构造出来。

第六步是滚动窗口。代码中使用的是：

```text
TumblingProcessingTimeWindows
```

它会按照处理时间把一段时间内的样本聚合成一个小批量任务。比如窗口内累计到了至少 4 条样本，就会组装成一个 JSON 训练任务。这个任务里包含窗口开始时间、窗口结束时间、样本数量、起止样本 ID，以及最关键的 `sampleLines`。

第七步是 Redis Sink。Flink 会把窗口任务写入：

```text
task:todo
```

同时也会写一份 `task:last:todo`，方便我们调试时查看最近一次生成的训练任务。

接下来是 Python 端。Python 启动的是：

```text
models/train_worker.py
```

这个 worker 会使用 `BLPOP` 阻塞监听 Redis 的 `task:todo` 队列。只要 Flink 写入一个训练任务，Python 就会立即拿到任务并开始处理。

Python 第一件事是解析 Redis 里的 JSON 任务，然后优先读取任务中的 `sampleLines`。这些样本就是 Flink 滚动窗口实时聚合出来的训练样本。如果没有 `sampleLines`，才会回退到 demo 数据；正常实时链路中应该使用 Flink 传过来的真实样本。

接着 Python 会把每一条 `sampleLine` 按 `\001` 切分，并按照 `SAMPLE_FIELDS` 还原成特征字典。这样就完成了从 Flink 文本样本到 Python 模型输入数据的转换。

然后 Python 调用核心函数：

```text
fine_tune_mmoe_rows
```

这个函数和前面全量训练讲到的是同一个函数。区别是，全量训练传入的是较大的 train/test 样本，而实时增量训练传入的是窗口内的小批量样本。它会加载当前 MMoE checkpoint，执行特征预处理，构造 DataLoader，然后进行小批量微调。

训练过程中，终端会打印真实训练指标，包括：

```text
loss
val_loss
auc
click_auc
like_auc
```

这些值不是随机模拟出来的，而是由当前窗口中的样本实际训练和验证得到的。训练完成后，Python 会保存新的 checkpoint，并把训练结果写回：

```text
task:done
task:last:done
```

所以这条实时增量训练链路的重点是：Kafka 和 MySQL 承接实时行为，Flink 负责实时特征计算和窗口聚合，Redis 负责训练任务触发，Python 负责真正的 MMoE 微调。它让用户刚刚发生的行为可以更快参与模型更新，而不是完全依赖离线全量训练。

演示时可以按这个顺序操作：先启动 Python worker，让它监听 Redis；再提交 Flink 实时训练任务；然后模拟用户浏览、点赞或收藏视频；接着打开 Kafka topic `nova_mmoe_train_samples` 查看实时样本；最后回到 Python 终端，可以看到增量训练任务被触发，并输出 loss 和 AUC 等训练指标。
