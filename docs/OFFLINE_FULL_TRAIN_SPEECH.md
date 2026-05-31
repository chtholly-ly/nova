# 准离线全量训练链路演讲稿

## 1. 开场总览

在大数据层面，我们总共用到了四条链路，涵盖了 Hive 数据仓库、Sqoop 数据导入工具、Flink 流批一体数据计算框架、Kafka 消息队列，以及 Shell 脚本的定时任务。

刚刚我们已经介绍了用 ES 搜索引擎实现快速检索，这里就不再重复说明。接下来重点介绍第一条链路，也就是准离线全量训练链路。

这条链路主要解决的问题是：系统中每天都会积累新的用户交互数据和视频特征数据，我们需要把这些历史数据定期导入 Hive，再通过 Flink Batch 计算出模型训练样本，最后交给 Python 侧的 MMoE 模型完成全量训练。

这条链路可以概括为：

```text
MySQL 历史数据
  -> Sqoop 批量导入 Hive
  -> Flink Batch 计算训练样本
  -> HDFS 保存 train/test 样本
  -> Redis 触发 Python 全量训练
  -> Python 训练 MMoE 并保存 checkpoint
```

## 2. Sqoop 导入 Hive

首先，我们在 node3 节点上启动 Sqoop 导入脚本，将 MySQL 中的 MMoE 交互数据批量导入 Hive。

为了保证演示环境的数据是干净的，演示时可以先删除旧表或旧分区，再重新导入。导入成功后，打开 HDFS 页面，可以看到 MySQL 中的表数据已经被写入到了 Hive 对应的 HDFS 目录下。

这里 Sqoop 的作用是做离线数据同步。它不参与模型训练，只负责把业务库中的历史交互数据搬到大数据平台中，形成后续 Flink Batch 可以处理的数据源。

后续在真实生产环境中，这一步不需要人工每天执行，可以通过 Shell 脚本配合 crontab 定时执行。例如每天凌晨把前一天的 MySQL 历史数据导入 Hive，保证 Hive 数仓中持续沉淀最新的训练数据。

## 3. Flink Batch 生成训练样本

数据进入 Hive 之后，我们启动 Flink 全量特征计算任务。在 Flink Web UI 中填写入口类和参数，然后提交执行。

入口类是：

```text
com.example.nova.flink.mmoe.MmoeFullFeatureBatchJob
```

这个任务读取两类 Hive 数据：

```text
mmoe_interactions_1000
mmoe_categories
```

第一张表是用户与视频的交互样本，包含 user_id、pid、点击、点赞、播放时长、作者、分类、用户画像等字段。第二张表是分类维表，用来补齐视频分类名称、父级分类等信息。

Flink 任务执行结束后，会在 HDFS 上生成训练集和测试集：

```text
/user/nova_mmoe/flink/full_train/dws_mmoe_train_samples/dt=日期
/user/nova_mmoe/flink/full_train/dws_mmoe_test_samples/dt=日期
```

需要说明的是，Flink 会自动创建这些 HDFS 输出目录，并写入 `part-00000` 这样的数据文件。但是 Flink 这里只是写 HDFS 文件，不会自动创建 Hive Metastore 里的 Hive 表。如果我们希望在 Hive 页面中看到 `dws_mmoe_train_samples` 和 `dws_mmoe_test_samples`，还需要额外执行建外部表或挂载分区的命令。

## 4. Flink 代码讲解

接下来我们看 Flink 代码。这里的核心不是训练模型，而是把 Hive 的历史数据加工成模型可以直接训练的样本。

第一步是 Source：

```text
HiveSource-mmoe_interactions
HiveSource-mmoe_categories
```

Flink 从 Hive 对应的 HDFS 路径读取交互日志和分类维表。读取后先经过 map 算子，把文本行解析成 Java 对象；再经过 filter 算子，过滤掉缺少用户、视频、作者、分类，或者播放时长异常的脏数据。

第二步是 join：

```text
join-category-dim
```

这里按照 `category_id` 将交互样本和分类维表关联起来，给样本补齐分类名称等特征。

第三步是 groupBy 和 reduceGroup：

```text
groupBy-author-aggregate-ctr-like
groupBy-category-aggregate-ctr-like
groupBy-user-aggregate-ctr
```

这一步会分别按作者、分类和用户聚合历史行为，计算平滑后的 CTR 和点赞率。这样模型不仅能看到单条行为，还能看到作者热度、分类偏好和用户活跃程度这些统计特征。

第四步是再次 join 统计特征：

```text
join-author-stats
join-category-stats
join-user-stats
```

Flink 把刚刚计算出的作者统计、分类统计、用户统计重新拼回每一条训练样本中。

第五步是 map 生成交叉特征：

```text
map-hour-gender-gender-category
```

这里会生成例如 `hour_gender`、`gender_category` 这样的交叉特征，让模型能学习不同时间、不同性别、不同内容分类之间的组合关系。

最后是 Sink：

```text
sink-hive-train-samples
sink-hive-test-samples
sink-mysql-mmoe-samples
```

Flink 按固定规则把样本分成训练集和测试集，写入 HDFS。同时，为了方便本地 Python 训练调试，也会把完整的 `sample_line` 写入 MySQL 样本表。任务全部执行完成后，Flink 会把一个全量训练任务写入 Redis：

```text
task:full:todo
```

这个 Redis 任务中不会存放大文件本身，而是存放训练样本路径、测试样本路径、日期分区、MySQL 样本表等元数据。

## 5. Python 核心训练函数讲解

Flink 计算完成后，我们启动 Python 全量训练 worker。worker 本身只是负责监听 Redis、读取任务和写回结果，真正执行模型训练的是下面这个函数：

```text
fine_tune_mmoe_rows
```

这个函数位于：

```text
models/real_mmoe_finetune.py
```

它接收 Flink 产出的训练样本 `rows`、任务 ID、训练轮数、学习率、batch size，以及可选的验证集 `validation_rows`。可以理解为：Flink 已经把大数据层面的样本准备好了，这个函数负责把样本真正送入 MMoE 模型训练。

第一步，它会先判断样本数量。因为样本太少时训练和 AUC 评估都没有意义，所以如果少于 4 条样本，会直接停止训练并抛出异常。

第二步，它会动态加载 MMoE 工程里的依赖，包括 PyTorch、DataLoader、TensorDataset、模型配置类、特征预处理类、MMoE 模型结构、focal loss，以及模型产物管理器。这样 worker 不需要自己处理模型细节，只需要把样本传进来即可。

第三步，它会构造训练配置。当前演示环境使用 CPU 训练，并根据样本数量自动调整 batch size，避免 batch size 大于样本数量。

第四步，它会加载之前离线训练保存下来的特征工程产物，包括类别特征编码器、数值特征归一化器、平滑统计特征，以及 embedding 所需要的类别基数。这样可以保证全量训练、增量训练和在线预测使用同一套特征处理方式。

第五步，它会创建 MMoE 模型结构，并加载当前版本的 checkpoint。这里不是从零开始训练，而是在当前已有模型权重的基础上继续 fine-tune。

第六步，它会把 Flink 传来的样本字典转换成 DataFrame，并执行数据清洗、交叉特征生成、平滑统计特征转换、类别编码和数值归一化。处理完成后，样本才会变成模型能够接受的数值特征和类别特征。

第七步，它会构造 PyTorch 的 DataLoader。每个 batch 中包含四部分：

```text
numerical     数值特征
categorical   类别特征
click_y       点击任务标签
like_y        点赞任务标签
```

第八步，进入正式训练循环。每个 epoch 中，模型会先进行前向传播，MMoE 同时输出两个任务的预测结果：点击预测 `pred_click` 和点赞预测 `pred_like`。

第九步，计算多任务 loss。点击任务使用 BCE 损失，点赞任务使用 focal loss，用来缓解正负样本不均衡的问题。最后按照配置里的权重，把两个任务的损失加权合并成最终 loss。

第十步，执行反向传播和参数更新。代码中还加入了梯度裁剪，避免小批量训练时梯度过大导致模型不稳定。

第十一步，每个 epoch 结束后，会在验证集上评估指标，包括：

```text
val_loss
click_auc
like_auc
auc
```

其中综合 `auc` 是点击 AUC 和点赞 AUC 的平均值。代码会保存验证集 AUC 最好的一轮模型权重，避免最后一轮过拟合。

最后，函数会把最佳模型权重保存成新的 checkpoint，并返回训练摘要。返回内容包括训练样本数、验证样本数、checkpoint 路径、每一轮训练历史、最终 loss 和最终 AUC。worker 拿到这些结果后，会写入 Redis 的 `task:full:done`，方便我们查看训练结果。

所以这一段 Python 的核心作用可以概括为：读取 Flink 产出的样本，复用原模型的特征工程和 checkpoint，执行 MMoE 多任务训练，并输出真实的 loss 和 AUC 指标。

## 6. 演示操作串词

下面我演示一下这条链路。

第一步，在 node3 上执行 Sqoop 导入脚本。这个脚本会把 MySQL 中的 `mmoe_interactions_1000` 数据导入到 Hive。执行完成后，我们可以在日志中看到导入的记录数，也可以打开 HDFS 页面查看 Hive 表目录下的数据文件。

第二步，启动 Flink Batch 任务。这里我填写入口类 `MmoeFullFeatureBatchJob`，并传入交互表路径、分类表路径、输出目录、日期分区和 Redis 地址。任务启动后，Flink 会依次执行 map、filter、join、groupBy、reduceGroup 和 sink 等算子。

第三步，任务执行完成后打开 HDFS。可以看到训练集和测试集已经生成到了 `dws_mmoe_train_samples` 和 `dws_mmoe_test_samples` 目录下。如果需要在 Hive 页面中查看，还需要把这些 HDFS 目录挂载成 Hive 外部表。

第四步，启动 Python 全量训练 worker。Python 会监听 Redis 中的 `task:full:todo`，拿到 Flink 写入的任务后，读取训练样本并开始训练 MMoE。终端中可以看到训练过程中的 loss、AUC 等指标，以及最终保存的 checkpoint 路径。

到这里，准离线全量训练链路就走完了。它的核心价值是把业务系统里的历史行为数据，经过 Sqoop、Hive 和 Flink 变成模型可训练的数据，再由 Python 模型训练程序完成全量训练，为后续推荐排序提供模型能力。

## 7. 一句话总结

这条准离线训练链路中，Sqoop 负责数据导入，Hive 负责历史数据沉淀，Flink Batch 负责特征计算和样本生成，Redis 负责训练任务触发，Python 负责 MMoE 模型训练。它把“业务数据”转化成了“模型能力”。
