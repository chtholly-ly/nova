# KuaiRand-NeuMF 推荐系统规格文档

> 版本：1.0
> 日期：2026-05-22
> 数据集：KuaiRand-27K
> 模型：KuaiShouNeuMF（多任务 Neural MF + 可选 DIN）

---

## 1. 项目概述

### 1.1 目标
基于 KuaiRand-27K 视频推荐日志，构建一个端到端的短视频推荐系统。系统在用户点击、长观看、点赞三个任务上联合学习，输出 CTR/CVR 类型的概率打分，并支持基于打分的 Top-N 推荐与离线评估。

### 1.2 范围
本规格覆盖以下能力：

- 原始日志/特征的批量预处理与流式预处理
- 多任务深度推荐模型（NeuMF + 用户行为序列 DIN 注意力）
- 全量训练、流式（分块 Parquet）训练、增量微调三种训练模式
- 多任务评估（AUC/LogLoss）与排序评估（HitRate@K / NDCG@K）
- 推理接口（单条预测 / 批量预测 / Top-K 推荐）
- 训练曲线、ROC、预测分布等可视化

### 1.3 非目标
- 不涉及在线服务（如 REST API、特征服务、向量召回服务）的部署
- 不涉及 A/B 实验、流量分桶等线上实验机制
- 不实现召回 + 粗排 + 精排的完整级联检索，本项目聚焦于排序模型本身

---

## 2. 技术栈与运行环境

| 组件 | 版本 | 说明 |
|------|------|------|
| Python | ≥ 3.9 | 推荐 3.10 / 3.11 |
| PyTorch | ≥ 2.0 | CUDA 可选 |
| pandas | ≥ 1.5 | 数据处理 |
| numpy | ≥ 1.24 | 数值计算 |
| scikit-learn | ≥ 1.3 | LabelEncoder / MinMaxScaler / 评估指标 |
| pyarrow | ≥ 14.0 | Parquet I/O（流式训练） |
| matplotlib | ≥ 3.7 | 可视化 |
| PyYAML | ≥ 6.0 | 配置加载 |
| pytest | ≥ 7.0 | 单元测试 |

运行平台：Windows / Linux，CPU 与 NVIDIA GPU（CUDA）均可。配置由 [config.yaml](../config.yaml) 控制设备选择（`training.device: "cuda" | "cpu"`）。

---

## 3. 数据规格

### 3.1 数据集来源
- 数据集：KuaiRand-27K（位于 [KuaiRand-27K/data/](../KuaiRand-27K/)）
- 主要文件：
  - `user_features_27k.csv`：用户静态特征（含 `onehot_feat*`、`follow_user_num`、`fans_user_num`、`friend_user_num`、`register_days` 等）
  - `video_features_basic_27k.csv`：视频基础特征（`video_duration`、`server_width`、`server_height`、`tag`、`music_type`）
  - `video_features_statistic_*.csv`：视频统计特征，约 21+ GB（`counts`、`show_cnt`、`play_cnt`、`play_duration`、`complete_play_cnt`、`valid_play_cnt`、`like_cnt`、`comment_cnt`、`share_cnt`、`collect_cnt`、`follow_cnt`）
  - `log_random_*.csv` / `log_standard_*.csv`：交互日志，包含 `user_id`、`video_id`、`date`、`is_click`、`long_view`、`is_like` 等列

### 3.2 标签定义
多任务监督信号，每条日志同时具备：

| 任务 | 列名 | 含义 |
|------|------|------|
| click | `is_click` | 用户是否点击观看（主任务） |
| long_view | `long_view` | 是否构成长观看（业务定义） |
| like | `is_like` | 是否点赞 |

任务名集合与权重在 [config.yaml](../config.yaml) 的 `model.task_names` 与 `model.task_weights` 中可配置。

### 3.3 数据切分
- 切分方式：**时间切分**（temporal split），按 `date` 升序后取前 `train_ratio` 的日期作为训练，其余作为测试。详见 [src/data/preprocess.py:149](../src/data/preprocess.py#L149)。
- 默认 `train_ratio = 0.7`。
- **不使用随机切分**，避免未来日期信息泄漏到训练集。

### 3.4 内存控制策略
1. **采样模式（默认）**：通过 `preprocessing.max_log_rows`（默认 25 万）限制读入的日志条数；视频统计特征基于实际出现的 `video_id` 子集加载。
2. **流式 / 全量模式**：`preprocessing.full_data: true` 时，
   - 使用 [src/data/preprocess.py:584](../src/data/preprocess.py#L584) 的 `fit_encoders_on_sample` 在采样上拟合编码器/标尺；
   - 使用 [src/data/preprocess.py:518](../src/data/preprocess.py#L518) 的 `chunked_preprocess` 将全量日志切块写为 Parquet（`data/processed/full_data/{train_chunks,test_chunks}/*.parquet`）；
   - 训练时由 [src/data/dataset.py:60](../src/data/dataset.py#L60) `ParquetCTRDataset`（`IterableDataset`）按文件 + 缓冲随机化流式读取。
3. **统计特征 Parquet 缓存**：首次运行将三个超大 CSV 转为单个 `video_stat_features.parquet`（Snappy 压缩，约 600 MB），后续运行直接读取，且支持 `pyarrow` 行级 push-down 过滤。
4. **冷启动用户过滤**：可通过 `preprocessing.min_user_interactions` 过滤交互少于阈值的用户。

---

## 4. 特征工程规格

参见 [src/data/preprocess.py:203](../src/data/preprocess.py#L203) `preprocess_features`。

### 4.1 用户侧特征
- ID 嵌入：`user_id` 经 `LabelEncoder` 转 `user_id_encoded`，进入 `nn.Embedding`
- One-Hot 类特征：自动检测列名以 `onehot_feat` 开头者，整数填充
- 数值特征：`follow_user_num`、`fans_user_num`、`friend_user_num`、`register_days`，统一 MinMax 归一化
- 目标编码（Target Encoding）：
  - `user_ctr_te`：训练集贝叶斯平滑后的用户 CTR（`smoothing=50`，先验取 `global_ctr`）
  - `user_imp_te`：`log1p(impression)`
- 时间特征：`date_dow`、`date_is_weekend`、`date_days`（距首日的天数）

### 4.2 视频侧特征
- ID 嵌入：`video_id` 经 `LabelEncoder` 后进入 `nn.Embedding`
- 数值特征：`video_duration`、`server_width`、`server_height` + 目标编码 `video_ctr_te` / `video_imp_te`
- 统计特征：所有 `_STAT_COLS` 列，先 `log1p(clip(0))` 抑制长尾，再 MinMax 归一化
- 类别 ID：`tag`、`music_type` 各自 `LabelEncoder` 编码

### 4.3 交叉特征
[src/data/preprocess.py:360](../src/data/preprocess.py#L360) 中显式构造四组用户×视频归一化特征乘积：

```
cross_user_ctr_te_norm_video_ctr_te_norm
cross_user_imp_te_norm_video_imp_te_norm
cross_user_ctr_te_norm_video_imp_te_norm
cross_user_imp_te_norm_video_ctr_te_norm
```

加入 `user_feat_cols`，由 MLP 进一步交互。

### 4.4 用户行为序列（DIN）
[src/data/preprocess.py:161](../src/data/preprocess.py#L161) `build_user_sequences`：

- 按 `(user_id_encoded, date)` 升序遍历，对每条样本收集**严格早于当前样本**的最近 `max_seq_len` 个 `video_id_encoded`
- 保证无未来信息泄漏
- 输出：
  - `seqs: int64 (N, max_seq_len)`，填充 0
  - `mask: float32 (N, max_seq_len)`，1=有效，0=padding
- 默认 `max_seq_len = 20`

---

## 5. 模型规格

### 5.1 KuaiShouNeuMF
源码：[src/model/neumf.py:45](../src/model/neumf.py#L45)

#### 结构
```
                ┌───────────────────────┐
user_id ───────►│ user Embedding (E)   │──┐
video_id ──────►│ video Embedding (E)  │──┤
user_features ─►│ Linear→ReLU→Dropout  │──┤
video_features►│ Linear→ReLU→Dropout   │──┤
                                          ▼
history_video_ids + mask (可选) ─► DIN Attention ─►
                                          ▼
                              Concat → Shared MLP
                              (Linear → BN → ReLU → Dropout) × L
                                          │
                          ┌───────────────┼────────────────┐
                          ▼               ▼                ▼
                   click head     long_view head      like head
                   (Linear→σ)     (Linear→σ)         (Linear→σ)
```

#### 关键超参（[config.yaml](../config.yaml) 默认）
| 名称 | 默认 | 说明 |
|------|------|------|
| `embed_dim` | 48 | 用户/视频 ID 嵌入维度 |
| `user_feat_hidden` | 48 | 用户稠密特征隐藏维度 |
| `video_feat_hidden` | 48 | 视频稠密特征隐藏维度 |
| `mlp_dims` | [96, 48, 24] | 共享 MLP 各层宽度 |
| `dropout` | 0.35 | MLP/特征网络 dropout |
| `use_bn` | true | MLP 是否加 BatchNorm |
| `use_din` | true | 是否启用 DIN |
| `max_seq_len` | 20 | DIN 历史序列最大长度 |
| `din_hidden` | 32 | DIN 注意力 MLP 隐藏维度 |
| `task_names` | ["click","long_view","like"] | 任务集合 |
| `task_weights` | {click:1, long_view:1, like:2} | 多任务 loss 加权 |

### 5.2 DIN Attention
[src/model/neumf.py:9](../src/model/neumf.py#L9) `DINAttention`：

- 输入：候选视频嵌入 `target_emb (B, D)`、历史序列嵌入 `(B, T, D)`、`mask (B, T)`
- 拼接四元组 `[h, t, h-t, h*t]` → MLP → softmax（对 padding 位 mask 至 -1e9）
- 输出：注意力加权聚合的历史向量 `(B, D)`

### 5.3 嵌入扩展（增量学习专用）
- `expand_user_embedding(new_num_users)` / `expand_video_embedding(new_num_videos)`
- 旧权重保留拷贝，新位置 Xavier 初始化
- 用于在新数据中出现未见过的 ID 时无须重建模型

---

## 6. 训练规格

源码：[src/train.py](../src/train.py)

### 6.1 损失函数
[src/train.py:13](../src/train.py#L13) 提供三种选项，通过 `training.loss_type` 切换：

- `focal`（默认）：`FocalLoss(alpha, gamma)`，正负样本极不均衡时使用
- `label_smooth`：`LabelSmoothingBCELoss(eps)`
- 其它：纯 `BCELoss`

多任务总 loss = Σ `task_weights[t] * criterion(pred_t, target_t)`。

### 6.2 优化器与正则化
- 优化器：`AdamW(lr, weight_decay)`
- 梯度裁剪：`nn.utils.clip_grad_norm_(grad_clip_norm)`，默认 `1.0`
- 学习率：
  - **Warmup**：前 `warmup_epochs` 轮线性升至 `base_lr`
  - **Cosine annealing**（默认开启）：剩余轮数 `CosineAnnealingLR(T_max=epochs-warmup_epochs, eta_min=1e-6)`
  - 或 `ReduceLROnPlateau`（`cosine_scheduler: false` 时启用）

### 6.3 训练循环
[src/train.py:243](../src/train.py#L243) `_train_loop`：

1. 每个 epoch 遍历 `train_loader`
2. 每 `eval_every_batches` 个 batch 做一次中间评估
3. 整个 epoch 结束后在验证集上计算指标
4. 以 `auc_click` 为选优标准，更新 `best_model.pt`
5. 连续 `early_stop_patience` 个 epoch 未提升则早停

### 6.4 三种训练模式

| 模式 | 入口 | 数据来源 | 触发条件 |
|------|------|----------|----------|
| 全量训练（in-memory） | `train_full` | 处理好的 pkl | 默认 |
| 流式训练 | `train_streaming` | `data/processed/full_data/*.parquet` | `preprocessing.full_data: true` |
| 增量微调 | `train_incremental` | 新原始数据目录 + 旧 checkpoint | `incremental.enabled: true` 或 CLI `--incremental` |

#### 增量微调要点（[src/train.py:572](../src/train.py#L572)）
- 复用旧 `encoders.pkl` / `feature_info.pkl`
- 对未见用户/视频通过 `_safe_label_encode` 分配递增 ID
- 调用 `expand_user_embedding` / `expand_video_embedding` 扩展嵌入
- 更小的 `lr`（默认 `1e-4`）、更少的 `epochs`（默认 2）、无 warmup
- 微调结束后回写更新的 `encoders.pkl` 与 `feature_info.pkl`

### 6.5 训练产物
| 文件 | 说明 |
|------|------|
| `checkpoints/best_model.pt` | 验证集 click AUC 最优 checkpoint，含 `model_state_dict`、`optimizer_state_dict`、`epoch`、`val_auc`、`val_loss` |
| `checkpoints/training_curves.png` | 训练/验证 loss + 各任务 AUC 曲线 |
| `checkpoints/roc_curve.png` | click 任务的 ROC |
| `checkpoints/pred_distribution.png` | 预测概率按真实标签的分布直方图 |

---

## 7. 评估规格

源码：[src/evaluate.py](../src/evaluate.py)

### 7.1 CTR 类指标
- `auc_{click,long_view,like}`：每个任务单独计算 ROC-AUC（[src/train.py:109](../src/train.py#L109) 中 `Trainer.evaluate`）
- 可选 `logloss_*`：[src/evaluate.py:153](../src/evaluate.py#L153) `evaluate_multitask_ctr` 单独提供

### 7.2 排序类指标
[src/evaluate.py:53](../src/evaluate.py#L53) `evaluate_recommendations`：

- 对每个测试用户：
  - 正样本：其在测试集出现的所有 `video_id_encoded`
  - 负样本：从全体测试视频中随机采样 `num_neg_samples`（默认 100）
  - 用模型对正负候选打分，按 `score_task`（默认 `click`）排序
- 指标：`HitRate@K` 与 `NDCG@K`，K ∈ {5, 10, 20}
- 排序 dataset 体量大时仅对单文件子集评估（流式模式下取第一个测试 chunk）

---

## 8. 推理与推荐规格

### 8.1 `Predictor`（[predict.py](../predict.py)）
- 从 `checkpoints/best_model.pt` 自适应推断模型结构（`embed_dim`、`mlp_dims`、是否 BN/DIN、任务名）
- 接口：
  - `predict(user_ids, video_ids, user_features, video_features, [history_*])`：批量打分，返回 `{task: np.ndarray}`
  - `predict_single(user_id, video_id)`：以零向量填充特征做单条预测
  - `recommend(user_id, candidate_video_ids=None, top_k=10, num_neg_samples=500, score_task="click")`：候选打分排序，返回 `[(原始 video_id, score), ...]`

### 8.2 `RecommendationEngine`（[src/recommend.py](../src/recommend.py)）
- 面向已构造好特征张量的批量推荐：
  - `recommend_for_user`：单用户 Top-N，支持 `exclude_video_ids` 排除已看
  - `recommend_for_users`：多用户批量 Top-N，支持 per-user 排除字典
- 仅依赖模型的 `forward`，不绑定特征/编码器细节

### 8.3 排除已看（`evaluation.exclude_seen`）
当配置为 `true` 时，推荐阶段应跳过用户已交互过的视频。该开关在评估中生效，线上推荐由调用方传入 `exclude_video_ids` 控制。

---

## 9. 配置规格

完整定义见 [config.yaml](../config.yaml)。

```yaml
data:
  raw_data_dir: "KuaiRand-27K/data"   # 原始 CSV 所在目录
  processed_dir: "data/processed"     # 预处理输出
  checkpoint_dir: "checkpoints"       # 模型与图表输出

model:
  embed_dim: 48
  user_feat_hidden: 48
  video_feat_hidden: 48
  mlp_dims: [96, 48, 24]
  dropout: 0.35
  task_names: ["click", "long_view", "like"]
  task_weights: {"click": 1.0, "long_view": 1.0, "like": 2.0}
  use_bn: true
  use_din: true
  max_seq_len: 20
  din_hidden: 32

training:
  lr: 0.001
  weight_decay: 0.001
  batch_size: 1024
  epochs: 30
  early_stop_patience: 5
  eval_every_batches: 5000
  device: "cuda"
  loss_type: "focal"          # focal | label_smooth | bce
  focal_alpha: 0.25
  focal_gamma: 1.0
  label_smoothing: 0.0
  grad_clip_norm: 1.0
  warmup_epochs: 1
  cosine_scheduler: true

incremental:
  enabled: false
  new_data_path: ""           # 留空使用 data.raw_data_dir
  lr: 1e-4
  epochs: 2
  batch_size: 1024
  early_stop_patience: 3
  cosine_scheduler: false

evaluation:
  top_n: 10
  exclude_seen: true

preprocessing:
  train_ratio: 0.7
  random_state: 42
  max_log_rows: 250000        # 0 表示无上限
  use_stat_features: true
  stat_chunksize: 100000
  full_data: false
  sample_rows: 500000
  chunksize: 100000
  min_user_interactions: 5
```

YAML 中所有学习率、`focal_*` 等数值字段使用显式浮点写法（如 `1e-4`、`0.001`），避免被解析为字符串。

---

## 10. 目录结构

```
recommender system/
├── config.yaml                      # 全局配置
├── requirements.txt
├── run.py                           # 入口：python run.py [--incremental]
├── predict.py                       # 推理 demo（单条/批量/Top-K）
├── csv_preview.py                   # CSV 预览辅助脚本
├── CLAUDE.md                        # 项目协作约定（中文回复等）
├── KuaiRand-27K/                    # 原始数据
├── data/
│   └── processed/                   # 预处理输出（pkl / parquet / npy）
├── checkpoints/                     # best_model.pt 与可视化图
├── src/
│   ├── main.py                      # Pipeline 编排
│   ├── train.py                     # 训练（全量/流式/增量）
│   ├── evaluate.py                  # 评估指标与排序评估
│   ├── recommend.py                 # 推荐引擎
│   ├── incremental_train.py         # （独立增量入口，可选）
│   ├── visualize.py                 # 训练曲线 / ROC / 分布图
│   ├── data/
│   │   ├── preprocess.py            # 特征工程与切分
│   │   └── dataset.py               # CTRDataset / ParquetCTRDataset
│   └── model/
│       └── neumf.py                 # KuaiShouNeuMF + DINAttention
├── docs/
│   ├── SPECIFICATION.md             # 本文档
│   ├── kuairand_neumf_model_knowledge.md
│   └── assets/                      # 架构图与流程图
└── tests/
    └── test_preprocess.py
```

---

## 11. 接口规格

### 11.1 CLI

```bash
# 默认：预处理 + 全量训练 + 评估
python run.py

# 增量微调（要求已存在 best_model.pt 与 encoders.pkl）
python run.py --incremental

# 推理示例
python predict.py
```

### 11.2 Python API

```python
# 训练
from src.train import train_full, train_streaming, train_incremental
model, trainer, history = train_full("config.yaml")

# 评估
from src.evaluate import evaluate_recommendations, evaluate_multitask_ctr
metrics = evaluate_recommendations(model, test_df, feature_info,
                                   device="cuda", k_values=(5,10,20),
                                   num_neg_samples=100)

# 推理
from predict import Predictor
p = Predictor(checkpoint_dir="checkpoints", processed_dir="data/processed")
recs = p.recommend(user_id="...", top_k=10)
```

---

## 12. 数据流时序

```
raw CSV ──load_and_merge_logs─► logs (DataFrame)
                          │
                          ├──load_and_merge_video_features─► (basic, stat) ──┐
user_features_27k.csv ────┘                                                  │
                                                                              ▼
                                              merge_features_to_logs → merged DF
                                                                              │
                                              temporal_split → train_df / test_df
                                                                              │
                                              preprocess_features → train/test 处理后 DF
                                                                  + encoders + feature_info
                                                                  + (train/test)_seqs + masks
                                                                              │
                              save_processed_data → data/processed/{*.pkl, *.npy}
                                                                              │
                                          CTRDataset / ParquetCTRDataset → DataLoader
                                                                              │
                                                       Trainer._train_loop  →  best_model.pt
                                                                              │
                                                   evaluate (AUC) + evaluate_recommendations
                                                                              │
                                                            visualize → checkpoints/*.png
```

---

## 13. 测试与验证

- 单元测试位于 [tests/test_preprocess.py](../tests/test_preprocess.py)，覆盖预处理关键函数
- 运行：

```bash
pytest tests/ -v
```

- 端到端冒烟：使用小数据（`max_log_rows: 50000`、`epochs: 2`）执行 `python run.py`，验证 pipeline 不中断并产出 `best_model.pt`

---

## 14. 已知边界与扩展点

- 训练数据规模：当前默认采样 25 万行；`full_data: true` 可处理全量但需较大磁盘空间（Parquet 缓存 + chunk）
- 冷启动用户：特征用零向量填充；推荐 demo `Predictor.recommend` 在缺失用户特征时给出粗略打分
- 增量训练仅扩展嵌入表，不修改 MLP / 特征列；新增列需要重新做全量训练
- 评估 `evaluate_recommendations` 对每个用户独立采样负例，时间复杂度与用户数线性；超大测试集应额外采样用户
- 多 GPU / 混合精度训练目前未启用，可作为后续扩展
- 当前推理脚本 `Predictor.predict_single` 以零向量填充特征，是简化实现，线上场景应接入真实特征服务

---

## 15. 变更管理

后续重大变更（新增任务、引入新模型、修改特征列）应：

1. 更新本文档对应章节
2. 在 [docs/](.) 下补充对应设计文档（参考 `superpowers/specs/`）
3. 同步更新 [config.yaml](../config.yaml) 的默认值
4. 必要时补充 `tests/` 单元测试

