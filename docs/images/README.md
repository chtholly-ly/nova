# 推荐流程图片索引

本目录存放推荐系统相关流程图，可直接用于 Markdown 文档、论文截图或答辩 PPT。

## 图片列表

| 图片 | 说明 |
| --- | --- |
| `recommendation-overall-flow.svg` | 推荐整体流程：数据输入、召回、粗排、精排、重排、Redis 缓存 |
| `recall-flow.svg` | 召回流程：Flink 协同过滤召回、Flink 知识推荐召回、Redis 候选集合并 |
| `coarse-rank-flow.svg` | 粗排流程：召回候选、特征构建、MMoE 粗排、Top 50 输出 |
| `fine-rank-flow.svg` | 精排流程：粗排结果、精排特征、KuaiRand 精排、Top 20 输出 |
| `incremental-finetune-flow.svg` | 增量微调流程：行为日志、Flink 触发、Redis/Kafka 任务、训练 worker |
| `rerank-flow.svg` | 重排流程：精排列表、多样性规则、最终推荐结果 |

## Markdown 引用示例

```md
![推荐整体流程](docs/images/recommendation-overall-flow.svg)
![召回流程](docs/images/recall-flow.svg)
![粗排流程](docs/images/coarse-rank-flow.svg)
![精排流程](docs/images/fine-rank-flow.svg)
![增量微调流程](docs/images/incremental-finetune-flow.svg)
![重排流程](docs/images/rerank-flow.svg)
```

