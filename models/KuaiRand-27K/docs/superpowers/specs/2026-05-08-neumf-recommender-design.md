# KuaiShou-NeuMF 短视频推荐系统设计

## 1. 概述

基于 KuaiRand-27K 数据集构建短视频推荐系统，使用 Neural Matrix Factorization (NeuMF) 模型预测用户点击率 (CTR)，并基于预测结果生成 Top-N 个性化推荐列表。

**核心目标**：给定用户，预测其对候选视频的点击概率，生成 Top-10 推荐列表。

**在线学习支持**：模型需支持增量更新，能够在接收新用户行为数据后快速更新参数，无需全量重训。

**数据集**：
- 用户特征 (`user_features_27k.csv`)：27K 用户，含活跃度、关注/粉丝数、注册天数、18维onehot特征
- 视频基础特征 (`video_features_basic_27k.csv`)：video_id、作者、类型、时长、分辨率、音乐、标签
- 视频统计特征 (`video_features_statistic_27k_*.csv`)：播放数、点赞数、评论数、分享数等
- 用户行为日志 (`log_*.csv`)：用户-视频交互记录，含 is_click, is_like, play_time_ms 等20+行为标签

## 2. 整体架构与数据流

**模型**：KuaiShou-NeuMF

```
输入层
  ├── User ID Embedding (user_id → 64维)
  ├── Video ID Embedding (video_id → 64维)
  ├── User Features (18维onehot + 数值特征) → Dense → 32维
  └── Video Features (basic + statistics) → Dense → 32维
      ↓
拼接层 (64+64+32+32 = 192维)
      ↓
MLP (192 → 128 → 64 → 32 → 1)
      ↓
Sigmoid输出 → 点击概率 p(click=1)
```

**数据流**：
1. 日志数据提供 `(user_id, video_id, is_click)` 三元组和 `date` 时间戳
2. 用户特征 merge 到日志（按 user_id）
3. 视频基础特征 + 统计特征 merge 到日志（按 video_id）
4. 时序划分：按 `date` 排序，前70%训练，后30%测试
5. 负样本：日志中 `is_click=0` 即为负样本，无需额外采样

**特征预处理**：
- 用户 onehot 特征 (onehot_feat0~17)：保持原值作为类别特征
- 数值特征（关注数、粉丝数、注册天数等）：MinMax 归一化
- 视频 tag、music_type：做 Embedding
- 视频统计特征（播放数、点赞数等）：log1p 变换后归一化
- 时间特征：从 `date` 和 `hourmin` 提取小时、星期几

## 3. 模型实现细节

**模型类**：`KuaiShouNeuMF` (PyTorch)

- User ID Embedding: nn.Embedding(num_users, 64)
- Video ID Embedding: nn.Embedding(num_videos, 64)
- User Features 处理: Linear(user_feat_dim, 32) → ReLU → Dropout(0.2)
- Video Features 处理: Linear(video_feat_dim, 32) → ReLU → Dropout(0.2)
- MLP: 192 → 128 → 64 → 32 → 1，每层后 ReLU + Dropout(0.2)
- 输出: Sigmoid 激活

**训练配置**：
- 损失函数：BCELoss
- 优化器：AdamW，lr=1e-3，weight_decay=1e-4
- 批次大小：1024，Epochs：20
- 负样本：日志中 is_click=0 的行（已包含）

**增量更新（在线学习）**：
- **触发方式**：按时间窗口（如每天）或数据量阈值（如新增1万条交互）触发增量训练
- **训练策略**：加载已有模型参数，用新数据继续训练（小学习率 lr=1e-4），仅跑1-3个epoch防止灾难性遗忘
- **Embedding 扩展**：当新用户/新视频出现时，扩展 Embedding 表大小，新 ID 用 Xavier 初始化，旧参数保持不变
- **检查点管理**：每次增量更新后保存模型快照，支持回滚
- **冷启动处理**：新用户/视频缺少历史行为时，使用用户特征/视频特征代替 ID embedding（取平均或零向量）

**评估指标**：
- CTR 预测：AUC、LogLoss
- Top-N 推荐：Hit Rate@10、NDCG@10

**Top-N 推荐生成**：
1. 对每个用户，预测所有未观看视频的 CTR
2. 按预测 CTR 降序排序
3. 取 Top-10 作为推荐列表
4. 排除训练集中已点击的视频

## 4. 工程结构与数据预处理

**文件结构**：

```
recommender system/
├── KuaiRand-27K/
│   ├── data/                          # 原始数据
│   └── load_data_27k.py
├── src/
│   ├── data/
│   │   ├── __init__.py
│   │   ├── preprocess.py              # 数据预处理
│   │   └── dataset.py                 # PyTorch Dataset + DataLoader
│   ├── model/
│   │   ├── __init__.py
│   │   └── neumf.py                   # KuaiShouNeuMF 模型
│   ├── train.py                       # 全量训练脚本
│   ├── incremental_train.py           # 增量训练脚本（在线学习）
│   ├── evaluate.py                    # 评估脚本
│   └── recommend.py                   # Top-N 推荐生成
├── checkpoints/                       # 模型快照（含增量更新）
├── config.yaml                        # 超参数配置
├── requirements.txt                   # 依赖
└── docs/superpowers/specs/
    └── 2026-05-08-neumf-recommender-design.md
```

**数据预处理流程** (`preprocess.py`)：
1. 合并日志：读取所有 `log_*.csv`（random + standard 多个part），concat 为统一 DataFrame
2. 合并视频特征：将 `video_features_basic_27k.csv` 与3个 `video_features_statistic_27k_part*.csv` 按 video_id 合并为一个视频特征表
3. 时序划分：按 `date` 列排序，前70%训练，后30%测试
4. 特征合并：用户特征（user_id）、完整视频特征（video_id）分别 merge 到训练/测试集
5. 特征工程：类别特征标签编码，数值特征 log1p + MinMax，onehot 直接拼接
6. 输出：训练集 `.pkl`、测试集 `.pkl`、特征编码映射 `.json`

## 5. 潜在改进方向

- 加入用户行为序列建模（DIN/DIEN）捕捉兴趣演化
- 多任务学习：同时预测点击、点赞、评论等多个目标
- A/B 测试框架：在线评估不同模型版本的效果
