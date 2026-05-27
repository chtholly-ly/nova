"""
完整推荐系统 - 工业级实战最终版 (修复 NaN 崩溃 / K-Fold目标编码 / 全链路防泄露)
========================

包含完整的推荐流程：
1. 召回层：基于Item-CF的协同过滤 (极速版)
2. 初排层：基于统计特征的快速排序
3. 精排层：MMoE多任务深度学习模型 (LOO目标编码 + Focal Loss对抗极度不平衡)
4. 重排层：多样性和业务规则调整
"""

import torch
import torch.nn as nn
import torch.nn.functional as F
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import KFold
from sklearn.metrics import roc_curve, auc, confusion_matrix
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
from collections import defaultdict, Counter
import os
import sys
import logging
import argparse
from datetime import datetime
import warnings
import copy
from tqdm import tqdm
from models.model_artifacts import ModelArtifactManager

warnings.filterwarnings('ignore')


# ==========================================
# 算法核心组件
# ==========================================
def focal_loss(inputs, targets, alpha=0.975, gamma=2.0):
    """
    专门针对 2.5% 点赞率极度不平衡的 Focal Loss。
    alpha=0.975 意味着正样本被极其重视，负样本权重极低。
    """
    bce_loss = F.binary_cross_entropy(inputs, targets, reduction='none')
    pt = torch.exp(-bce_loss)
    alpha_t = targets * alpha + (1 - targets) * (1 - alpha)
    f_loss = alpha_t * (1 - pt) ** gamma * bce_loss
    return f_loss.mean()


class SafeLabelEncoder:
    """安全类别编码器：完美解决 OOV 未知词问题"""

    def __init__(self):
        self.mapping = {}
        self.vocab_size = 2  # 0: Padding, 1: <UNK>

    def fit(self, values):
        unique_vals = pd.Series(values).dropna().unique()
        for v in unique_vals:
            if v not in self.mapping:
                self.mapping[v] = self.vocab_size
                self.vocab_size += 1

    def transform(self, values):
        return pd.Series(values).map(self.mapping).fillna(1).astype(int)

    def fit_transform(self, values):
        self.fit(values)
        return self.transform(values)


# ==========================================
# 配置部分
# ==========================================
class Config:
    DATA_PATH = "dataset/interaction.csv"
    TOY_DATASET_PATH = "dataset/toy_dataset.csv"

    TOY_SAMPLE_SIZE = 500000  # 实验级数据量，可随时改 None 跑全量
    RANDOM_SEED = 42

    BATCH_SIZE = 512
    LEARNING_RATE = 0.001
    EPOCHS = 20
    WEIGHT_DECAY = 1e-3

    NUMERICAL_FEATURES = [
        'author_fans_count', 'duration', 'age', 'mod_price',
        'author_smoothed_ctr', 'author_smoothed_like',
        'category_smoothed_ctr', 'category_smoothed_like',
        'user_smoothed_ctr'
    ]
    CATEGORICAL_FEATURES = [
        'author_id', 'category_id', 'category_level',
        'parent_id', 'root_id', 'p_hour', 'gender',
        'hour_gender', 'gender_category'
    ]
    CLICK_TARGET = 'click'
    LIKE_TARGET = 'cvm_like'

    CLICK_LOSS_WEIGHT = 1.0
    LIKE_LOSS_WEIGHT = 5.0

    TRAIN_SPLIT = 0.8
    VAL_SPLIT = 0.1
    TEST_SPLIT = 0.1
    DEVICE = 'cuda' if torch.cuda.is_available() else 'cpu'

    RECAll_TOP_K = 100
    PRE_RANK_TOP_K = 30
    RANK_TOP_K = 20
    FINAL_TOP_K = 10
    MAX_SAME_AUTHOR = 2


# ==========================================
# 日志系统
# ==========================================
def setup_logger(log_dir='logs', log_name='complete_system'):
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_file = os.path.join(log_dir, f'{log_name}_{timestamp}.log')
    logger = logging.getLogger('RecSys')
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()

    file_h = logging.FileHandler(log_file, encoding='utf-8')
    file_h.setLevel(logging.DEBUG)
    file_h.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))

    console_h = logging.StreamHandler()
    console_h.setLevel(logging.INFO)
    console_h.setFormatter(logging.Formatter('\033[97m%(asctime)s - %(message)s\033[0m'))

    logger.addHandler(file_h)
    logger.addHandler(console_h)
    return logger, log_file


FIGURES_DIR = 'figures'


def save_figure(fig, name):
    if not os.path.exists(FIGURES_DIR):
        os.makedirs(FIGURES_DIR)
    path = os.path.join(FIGURES_DIR, name)
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    return path


# ==========================================
# 数据预处理模块 (包含 K-Fold 目标编码)
# ==========================================
class DataPreprocessor:
    def __init__(self, config, logger):
        self.config = config
        self.logger = logger
        self.encoders = {col: SafeLabelEncoder() for col in config.CATEGORICAL_FEATURES}
        self.scaler = StandardScaler()

    def load_and_sample_data(self):
        self.logger.info("【数据加载】开始加载全量数据并执行时序截断...")
        if os.path.exists(self.config.TOY_DATASET_PATH):
            self.logger.info(f"使用现有数据集: {self.config.TOY_DATASET_PATH}")
            df = pd.read_csv(self.config.TOY_DATASET_PATH)
        else:
            df_full = pd.read_csv(self.config.DATA_PATH)
            time_col = next((c for c in ['p_date', 'exposed_time', 'timestamp'] if c in df_full.columns), None)

            if time_col:
                df_full = df_full.sort_values(time_col).reset_index(drop=True)
                self.logger.info(f"✓ 已按 {time_col} 全局时序排序")

            if self.config.TOY_SAMPLE_SIZE and len(df_full) > self.config.TOY_SAMPLE_SIZE:
                df = df_full.tail(self.config.TOY_SAMPLE_SIZE).reset_index(drop=True)
                self.logger.info(f"✓ 截取最近 {self.config.TOY_SAMPLE_SIZE} 条时序连续数据")
            else:
                df = df_full.copy()
            df.to_csv(self.config.TOY_DATASET_PATH, index=False)
        return df

    def clean_data(self, df):
        self.logger.info("【数据清洗】执行基础清洗 (含 NaN 填充)...")
        num_cols = [c for c in self.config.NUMERICAL_FEATURES if c in df.columns]
        cat_cols = [c for c in self.config.CATEGORICAL_FEATURES if c in df.columns]

        for col in num_cols: df[col].fillna(df[col].median(), inplace=True)
        for col in cat_cols: df[col].fillna('unknown', inplace=True)

        if 'watch_time' in df.columns and 'duration' in df.columns:
            invalid_cnt = (df['watch_time'] > df['duration']).sum()
            if invalid_cnt > 0:
                df = df[df['watch_time'] <= df['duration']].copy()
                self.logger.warning(f"⚠️ 剔除了 {invalid_cnt} 条观看时长异常数据")
        return df

    def create_cross_features(self, df):
        if 'p_hour' in df.columns and 'gender' in df.columns:
            df['hour_gender'] = df['p_hour'].astype(str) + '_' + df['gender'].astype(str)
        if 'gender' in df.columns and 'category_id' in df.columns:
            df['gender_category'] = df['gender'].astype(str) + '_' + df['category_id'].astype(str)
        return df

    def _calc_stats_on_fold(self, source_df, target_df, alpha=50):
        """【修复 1】特征依赖拓扑重排 & 终极全局均值兜底防止 NaN"""
        gl_click = source_df[self.config.CLICK_TARGET].mean()
        gl_like = source_df[self.config.LIKE_TARGET].mean()

        res_df = pd.DataFrame(index=target_df.index)

        # 必须先算类目，才能为后续的作者做类目兜底！
        for feat in ['category_id', 'author_id', 'user_id']:
            if feat not in source_df.columns: continue
            cur_alpha = 10 if feat == 'user_id' else alpha

            stats = source_df.groupby(feat).agg(
                c_sum=(self.config.CLICK_TARGET, 'sum'), c_cnt=(self.config.CLICK_TARGET, 'count'),
                l_sum=(self.config.LIKE_TARGET, 'sum'), l_cnt=(self.config.LIKE_TARGET, 'count')
            )
            stats['s_ctr'] = (stats['c_sum'] + cur_alpha * gl_click) / (stats['c_cnt'] + cur_alpha)
            stats['s_like'] = (stats['l_sum'] + cur_alpha * gl_like) / (stats['l_cnt'] + cur_alpha)

            stat_dict = stats[['s_ctr', 's_like']].to_dict('index')

            # Map 到 Target，缺失的先赋 NaN 以便触发精确兜底
            res_df[f'{feat}_ctr'] = target_df[feat].map(lambda x: stat_dict.get(x, {}).get('s_ctr', np.nan))
            res_df[f'{feat}_like'] = target_df[feat].map(lambda x: stat_dict.get(x, {}).get('s_like', np.nan))

            # 1级兜底：作者特征用类目均值兜底
            if feat == 'author_id' and 'category_id_ctr' in res_df.columns:
                res_df[f'{feat}_ctr'].fillna(res_df['category_id_ctr'], inplace=True)
                res_df[f'{feat}_like'].fillna(res_df['category_id_like'], inplace=True)

            # 2级兜底（终极绝对防御）：所有列用全局大盘均值兜底，彻底消灭 NaN
            res_df[f'{feat}_ctr'].fillna(gl_click, inplace=True)
            res_df[f'{feat}_like'].fillna(gl_like, inplace=True)

        return res_df

    def add_smoothed_features_kfold(self, train_df, alpha=50, n_splits=5):
        self.logger.info(f"【目标编码】在[训练集]执行 {n_splits}-Fold 目标编码 (杜绝自身泄露)...")
        kf = KFold(n_splits=n_splits, shuffle=True, random_state=self.config.RANDOM_SEED)
        out_dfs = []

        for tr_idx, val_idx in kf.split(train_df):
            X_tr, X_val = train_df.iloc[tr_idx], train_df.iloc[val_idx]
            fold_res = self._calc_stats_on_fold(X_tr, X_val, alpha)
            out_dfs.append(fold_res)

        final_res = pd.concat(out_dfs).sort_index()

        train_df['author_smoothed_ctr'] = final_res['author_id_ctr']
        train_df['author_smoothed_like'] = final_res['author_id_like']
        train_df['category_smoothed_ctr'] = final_res['category_id_ctr']
        train_df['category_smoothed_like'] = final_res['category_id_like']
        train_df['user_smoothed_ctr'] = final_res['user_id_ctr']

        self.global_stats_df = train_df
        return train_df

    def transform_smoothed_features(self, df, alpha=50):
        self.logger.info("【目标编码】应用全局统计量至验证/测试集...")
        res_df = self._calc_stats_on_fold(self.global_stats_df, df, alpha)

        df['author_smoothed_ctr'] = res_df['author_id_ctr']
        df['author_smoothed_like'] = res_df['author_id_like']
        df['category_smoothed_ctr'] = res_df['category_id_ctr']
        df['category_smoothed_like'] = res_df['category_id_like']
        df['user_smoothed_ctr'] = res_df['user_id_ctr']
        return df

    def fit_transform_encoders_scalers(self, train_df):
        self.logger.info("【特征编码】在[训练集]上 Fit & Transform 编码器和归一化器")
        for col in self.config.CATEGORICAL_FEATURES:
            if col in train_df.columns:
                train_df[col] = self.encoders[col].fit_transform(train_df[col])
        if self.config.NUMERICAL_FEATURES:
            train_df[self.config.NUMERICAL_FEATURES] = self.scaler.fit_transform(
                train_df[self.config.NUMERICAL_FEATURES])
        return train_df

    def transform_encoders_scalers(self, df):
        for col in self.config.CATEGORICAL_FEATURES:
            if col in df.columns:
                df[col] = self.encoders[col].transform(df[col])
        if self.config.NUMERICAL_FEATURES:
            df[self.config.NUMERICAL_FEATURES] = self.scaler.transform(df[self.config.NUMERICAL_FEATURES])
        return df


# ==========================================
# 召回、初排、重排层
# ==========================================
class CollaborativeFilteringRecall:
    def __init__(self, config, logger):
        self.config = config;
        self.logger = logger
        self.item_sim = {};
        self.user_history = {}

    def build_model(self, train_df):
        self.logger.info("【召回层】仅使用[训练集]构建 Item-CF...")
        item_col = 'pid' if 'pid' in train_df.columns else 'category_id'

        clicked = train_df[train_df[self.config.CLICK_TARGET] == 1]
        self.user_history = clicked.groupby('user_id')[item_col].agg(list).to_dict()

        item_cooc = defaultdict(lambda: defaultdict(int))
        item_pop = defaultdict(int)

        for items in self.user_history.values():
            u_items = list(set(items))
            for i in range(len(u_items)):
                item_pop[u_items[i]] += 1
                for j in range(i + 1, len(u_items)):
                    item_cooc[u_items[i]][u_items[j]] += 1
                    item_cooc[u_items[j]][u_items[i]] += 1

        for i, related in item_cooc.items():
            self.item_sim[i] = {}
            for j, count in related.items():
                self.item_sim[i][j] = count / (item_pop[i] + item_pop[j] - count)
        self.global_popular_items = train_df[item_col].value_counts().index.tolist()

    def recall(self, user_id, top_k=None):
        top_k = top_k or self.config.RECAll_TOP_K
        history = self.user_history.get(user_id, [])
        if not history: return self.global_popular_items[:top_k]

        scores = defaultdict(float)
        for h_item in history:
            for cand, sim in self.item_sim.get(h_item, {}).items():
                if cand not in history: scores[cand] += sim

        res = [i for i, _ in sorted(scores.items(), key=lambda x: x[1], reverse=True)[:top_k]]
        if len(res) < top_k:
            res.extend([i for i in self.global_popular_items if i not in res and i not in history][:top_k - len(res)])
        return res


class PreRanking:
    def __init__(self, config, logger):
        self.config = config;
        self.logger = logger;
        self.item_stats = {}

    def build_statistics(self, train_df):
        self.logger.info("【初排层】仅使用[训练集]构建初排统计...")
        item_col = 'pid' if 'pid' in train_df.columns else 'category_id'
        stats = train_df.groupby(item_col).agg(
            {self.config.CLICK_TARGET: 'mean', self.config.LIKE_TARGET: 'mean'}
        ).reset_index()
        for _, r in stats.iterrows():
            self.item_stats[r[item_col]] = {'ctr': r[self.config.CLICK_TARGET], 'like': r[self.config.LIKE_TARGET]}

    def pre_rank(self, candidate_items, top_k=None):
        top_k = top_k or self.config.PRE_RANK_TOP_K
        scored = [
            (i, 0.6 * self.item_stats.get(i, {'ctr': 0.5})['ctr'] + 0.4 * self.item_stats.get(i, {'like': 0.1})['like'])
            for i in candidate_items]
        scored.sort(key=lambda x: x[1], reverse=True)
        return [i for i, _ in scored[:top_k]]


class ReRanking:
    def __init__(self, config, logger):
        self.config = config;
        self.logger = logger

    def re_rank(self, ranked_items, item_metadata_dict):
        auth_cnt = defaultdict(int);
        filtered = []
        for item, score in ranked_items:
            aid = item_metadata_dict.get(item, {}).get('author_id')
            if aid and auth_cnt[aid] >= self.config.MAX_SAME_AUTHOR: continue
            filtered.append((item, score))
            if aid: auth_cnt[aid] += 1
        cat_seen = set();
        diverse = []
        for item, score in filtered:
            cid = item_metadata_dict.get(item, {}).get('category_id')
            if cid and cid in cat_seen:
                diverse.append((item, score * 0.8))
            else:
                diverse.append((item, score))
                if cid: cat_seen.add(cid)
        diverse.sort(key=lambda x: x[1], reverse=True)
        return diverse[:self.config.FINAL_TOP_K]


# ==========================================
# 精排层：MMoE多任务模型
# ==========================================
class MMoEModel(nn.Module):
    def __init__(self, num_numerical, num_categorical, cardinalities, embed_dim=16, num_experts=4):
        super(MMoEModel, self).__init__()
        self.num_categorical = num_categorical

        self.embedding_layers = nn.ModuleList()
        for vocab_size in cardinalities:
            dynamic_dim = max(8, min(64, int(6 * (vocab_size ** 0.25))))
            self.embedding_layers.append(
                nn.Embedding(num_embeddings=vocab_size, embedding_dim=dynamic_dim, padding_idx=0))

        total_embed_dim = sum([layer.embedding_dim for layer in self.embedding_layers])
        input_dim = num_numerical + total_embed_dim
        expert_dim = 32

        self.experts = nn.ModuleList([
            nn.Sequential(nn.Linear(input_dim, expert_dim), nn.ReLU(), nn.Linear(expert_dim, expert_dim), nn.ReLU())
            for _ in range(num_experts)
        ])
        self.gate_click = nn.Sequential(nn.Linear(input_dim, num_experts), nn.Softmax(dim=1))
        self.gate_like = nn.Sequential(nn.Linear(input_dim, num_experts), nn.Softmax(dim=1))
        self.click_tower = nn.Sequential(nn.Linear(expert_dim, 32), nn.ReLU(), nn.Dropout(0.5), nn.Linear(32, 1),
                                         nn.Sigmoid())
        self.like_tower = nn.Sequential(nn.Linear(expert_dim, 32), nn.ReLU(), nn.Dropout(0.5), nn.Linear(32, 1),
                                        nn.Sigmoid())

    def forward(self, numerical, categorical):
        emb = [self.embedding_layers[i](categorical[:, i]) for i in range(self.num_categorical)]
        feat = torch.cat([numerical] + emb, dim=1)
        expert_stack = torch.stack([e(feat) for e in self.experts], dim=1)
        w_click = torch.bmm(self.gate_click(feat).unsqueeze(1), expert_stack).squeeze(1)
        w_like = torch.bmm(self.gate_like(feat).unsqueeze(1), expert_stack).squeeze(1)
        return self.click_tower(w_click).squeeze(-1), self.like_tower(w_like).squeeze(-1)


class FineRanking:
    def __init__(self, config, logger):
        self.config = config;
        self.logger = logger;
        self.model = None

    def train(self, train_loader, val_loader, cardinalities):
        self.model = MMoEModel(
            num_numerical=len(self.config.NUMERICAL_FEATURES),
            num_categorical=len(self.config.CATEGORICAL_FEATURES),
            cardinalities=cardinalities
        )
        device = torch.device(self.config.DEVICE)
        self.model.to(device)
        optimizer = torch.optim.Adam(self.model.parameters(), lr=self.config.LEARNING_RATE,
                                     weight_decay=self.config.WEIGHT_DECAY)

        scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(optimizer, mode='max', factor=0.5, patience=2,
                                                               verbose=True)

        best_combined_auc = 0.0
        best_state_dict = None
        patience_counter = 0
        self.history = {
            'train_loss': [], 'val_loss': [],
            'val_click_auc': [], 'val_like_auc': [], 'combined_auc': []
        }

        for epoch in range(self.config.EPOCHS):
            self.model.train()
            train_loss = 0
            train_pbar = tqdm(train_loader, desc=f'Epoch {epoch + 1}/{self.config.EPOCHS} [Train]')
            for num, cat, click_y, like_y in train_pbar:
                num, cat, click_y, like_y = num.to(device), cat.to(device), click_y.to(device), like_y.to(device)
                optimizer.zero_grad()
                pred_c, pred_l = self.model(num, cat)

                c_loss = F.binary_cross_entropy(pred_c, click_y)
                l_loss = focal_loss(pred_l, like_y, alpha=0.975)

                loss = self.config.CLICK_LOSS_WEIGHT * c_loss + self.config.LIKE_LOSS_WEIGHT * l_loss
                loss.backward()
                optimizer.step()
                train_loss += loss.item()

            avg_train_loss = train_loss / len(train_loader)
            self.history['train_loss'].append(avg_train_loss)

            if val_loader:
                self.model.eval()
                val_loss = 0
                all_c_p, all_l_p, all_c_y, all_l_y = [], [], [], []
                with torch.no_grad():
                    for num, cat, click_y, like_y in val_loader:
                        num, cat = num.to(device), cat.to(device)
                        pred_c, pred_l = self.model(num, cat)

                        c_loss = F.binary_cross_entropy(pred_c, click_y.to(device))
                        l_loss = focal_loss(pred_l, like_y.to(device), alpha=0.975)

                        val_loss += (
                                    self.config.CLICK_LOSS_WEIGHT * c_loss + self.config.LIKE_LOSS_WEIGHT * l_loss).item()
                        all_c_p.extend(pred_c.cpu().numpy());
                        all_l_p.extend(pred_l.cpu().numpy())
                        all_c_y.extend(click_y.numpy());
                        all_l_y.extend(like_y.numpy())

                from sklearn.metrics import roc_auc_score
                val_c_auc = roc_auc_score(all_c_y, all_c_p) if len(set(all_c_y)) > 1 else 0.5
                val_l_auc = roc_auc_score(all_l_y, all_l_p) if len(set(all_l_y)) > 1 else 0.5

                combined_auc = 0.5 * val_c_auc + 0.5 * val_l_auc
                scheduler.step(combined_auc)

                avg_val_loss = val_loss / len(val_loader)
                self.history['val_loss'].append(avg_val_loss)
                self.history['val_click_auc'].append(val_c_auc)
                self.history['val_like_auc'].append(val_l_auc)
                self.history['combined_auc'].append(combined_auc)

                self.logger.info(
                    f"Epoch {epoch + 1} - Loss: {avg_val_loss:.4f}, Click AUC: {val_c_auc:.4f}, Like AUC: {val_l_auc:.4f}, Combined: {combined_auc:.4f}")

                if combined_auc > best_combined_auc:
                    best_combined_auc = combined_auc
                    best_state_dict = copy.deepcopy(self.model.state_dict())
                    patience_counter = 0
                    self.logger.info(f"✓ 保存最佳模型 (综合AUC: {combined_auc:.4f})")
                else:
                    patience_counter += 1

                if patience_counter >= 4:
                    self.logger.info("🛑 早停触发！结束训练。")
                    break

        self._plot_training_curves()

        if best_state_dict is not None:
            self.logger.info("🔄 正在将模型参数恢复至历史最佳状态...")
            self.model.load_state_dict(best_state_dict)
            if not os.path.exists('models'): os.makedirs('models')
            torch.save(self.model.state_dict(), 'models/complete_mmoe_model.pth')

    def _plot_training_curves(self):
        h = self.history
        if not h['train_loss']:
            return
        epochs = range(1, len(h['train_loss']) + 1)

        fig, axes = plt.subplots(1, 3, figsize=(18, 5))

        axes[0].plot(epochs, h['train_loss'], 'b-o', markersize=4, label='Train Loss')
        axes[0].plot(epochs, h['val_loss'], 'r-o', markersize=4, label='Val Loss')
        axes[0].set_xlabel('Epoch')
        axes[0].set_ylabel('Loss')
        axes[0].set_title('Training & Validation Loss')
        axes[0].legend()
        axes[0].grid(True, alpha=0.3)

        axes[1].plot(epochs, h['val_click_auc'], 'b-o', markersize=4, label='Click AUC')
        axes[1].plot(epochs, h['val_like_auc'], 'r-o', markersize=4, label='Like AUC')
        axes[1].set_xlabel('Epoch')
        axes[1].set_ylabel('AUC')
        axes[1].set_title('Validation AUC per Task')
        axes[1].legend()
        axes[1].grid(True, alpha=0.3)

        axes[2].plot(epochs, h['combined_auc'], 'g-o', markersize=4, label='Combined AUC')
        axes[2].set_xlabel('Epoch')
        axes[2].set_ylabel('AUC')
        axes[2].set_title('Combined AUC (0.5*Click + 0.5*Like)')
        axes[2].legend()
        axes[2].grid(True, alpha=0.3)

        plt.tight_layout()
        path = save_figure(fig, 'training_curves.png')
        self.logger.info(f"📊 训练曲线图已保存: {path}")

    def evaluate(self, data_loader):
        self.model.eval()
        device = torch.device(self.config.DEVICE)
        a_c_p, a_l_p, a_c_y, a_l_y = [], [], [], []
        with torch.no_grad():
            for num, cat, cy, ly in data_loader:
                pc, pl = self.model(num.to(device), cat.to(device))
                a_c_p.extend(pc.cpu().numpy());
                a_l_p.extend(pl.cpu().numpy())
                a_c_y.extend(cy.numpy());
                a_l_y.extend(ly.numpy())

        from sklearn.metrics import roc_auc_score
        c_auc = roc_auc_score(a_c_y, a_c_p) if len(set(a_c_y)) > 1 else 0.5
        l_auc = roc_auc_score(a_l_y, a_l_p) if len(set(a_l_y)) > 1 else 0.5

        self._plot_roc_curves(a_c_y, a_c_p, a_l_y, a_l_p, c_auc, l_auc)
        self._plot_confusion_matrices(a_c_y, a_c_p, a_l_y, a_l_p)

        return {'click_auc': c_auc, 'like_auc': l_auc}

    def _plot_roc_curves(self, c_y, c_p, l_y, l_p, c_auc_val, l_auc_val):
        fig, axes = plt.subplots(1, 2, figsize=(14, 6))

        fpr_c, tpr_c, _ = roc_curve(c_y, c_p)
        axes[0].plot(fpr_c, tpr_c, 'b-', linewidth=2, label=f'Click AUC = {c_auc_val:.4f}')
        axes[0].plot([0, 1], [0, 1], 'k--', alpha=0.5)
        axes[0].fill_between(fpr_c, tpr_c, alpha=0.15, color='blue')
        axes[0].set_xlabel('False Positive Rate')
        axes[0].set_ylabel('True Positive Rate')
        axes[0].set_title('Click Task - ROC Curve')
        axes[0].legend(loc='lower right')
        axes[0].grid(True, alpha=0.3)

        fpr_l, tpr_l, _ = roc_curve(l_y, l_p)
        axes[1].plot(fpr_l, tpr_l, 'r-', linewidth=2, label=f'Like AUC = {l_auc_val:.4f}')
        axes[1].plot([0, 1], [0, 1], 'k--', alpha=0.5)
        axes[1].fill_between(fpr_l, tpr_l, alpha=0.15, color='red')
        axes[1].set_xlabel('False Positive Rate')
        axes[1].set_ylabel('True Positive Rate')
        axes[1].set_title('Like Task - ROC Curve')
        axes[1].legend(loc='lower right')
        axes[1].grid(True, alpha=0.3)

        plt.tight_layout()
        path = save_figure(fig, 'roc_curves.png')
        self.logger.info(f"📊 ROC 曲线图已保存: {path}")

    def _plot_confusion_matrices(self, c_y, c_p, l_y, l_p):
        fig, axes = plt.subplots(1, 2, figsize=(12, 5))

        cm_c = confusion_matrix(c_y, (np.array(c_p) >= 0.5).astype(int))
        sns.heatmap(cm_c, annot=True, fmt='d', cmap='Blues', ax=axes[0])
        axes[0].set_title('Click Task - Confusion Matrix')
        axes[0].set_ylabel('Actual')
        axes[0].set_xlabel('Predicted')

        cm_l = confusion_matrix(l_y, (np.array(l_p) >= 0.5).astype(int))
        sns.heatmap(cm_l, annot=True, fmt='d', cmap='Oranges', ax=axes[1])
        axes[1].set_title('Like Task - Confusion Matrix')
        axes[1].set_ylabel('Actual')
        axes[1].set_xlabel('Predicted')

        plt.tight_layout()
        path = save_figure(fig, 'confusion_matrices.png')
        self.logger.info(f"📊 混淆矩阵图已保存: {path}")

    def predict_batch(self, num, cat):
        self.model.eval()
        with torch.no_grad():
            pc, pl = self.model(torch.FloatTensor(num).to(self.config.DEVICE),
                                torch.LongTensor(cat).to(self.config.DEVICE))
            return pc.cpu().numpy(), pl.cpu().numpy()

    def fine_rank(self, candidates, item_features_dict, top_k=None):
        top_k = top_k or self.config.RANK_TOP_K
        if not candidates or self.model is None: return [(i, 0.5) for i in candidates[:top_k]]
        num_l, cat_l, valid = [], [], []
        for i in candidates:
            if i in item_features_dict:
                num_l.append(item_features_dict[i]['numerical'])
                cat_l.append(item_features_dict[i]['categorical'])
                valid.append(i)
        if not valid: return [(i, 0.5) for i in candidates[:top_k]]
        pc, pl = self.predict_batch(np.array(num_l), np.array(cat_l))
        scores = [(v, 0.6 * c + 0.4 * l) for v, c, l in zip(valid, pc, pl)]
        scores.sort(key=lambda x: x[1], reverse=True)
        return scores[:top_k]


# ==========================================
# 系统流转 Controller
# ==========================================
class CompleteRecommendationSystem:
    def __init__(self):
        self.config = Config()
        self.logger, _ = setup_logger()
        self.prep = DataPreprocessor(self.config, self.logger)
        self.recall = CollaborativeFilteringRecall(self.config, self.logger)
        self.prerank = PreRanking(self.config, self.logger)
        self.rank = FineRanking(self.config, self.logger)
        self.rerank = ReRanking(self.config, self.logger)

    def run(self):
        raw_df = self.prep.load_and_sample_data()
        df = self.prep.clean_data(raw_df)
        df = self.prep.create_cross_features(df)

        n = len(df)
        train_end = int(n * self.config.TRAIN_SPLIT)
        val_end = int(n * (self.config.TRAIN_SPLIT + self.config.VAL_SPLIT))
        train_df = df[:train_end].copy()
        val_df = df[train_end:val_end].copy()
        test_df = df[val_end:].copy()

        self.logger.info("\n========== 开始无泄露特征工程 ==========")
        train_df = self.prep.add_smoothed_features_kfold(train_df, n_splits=5)
        val_df = self.prep.transform_smoothed_features(val_df)
        test_df = self.prep.transform_smoothed_features(test_df)

        train_df = self.prep.fit_transform_encoders_scalers(train_df)
        val_df = self.prep.transform_encoders_scalers(val_df)
        test_df = self.prep.transform_encoders_scalers(test_df)

        self.recall.build_model(train_df)
        self.prerank.build_statistics(train_df)

        from torch.utils.data import DataLoader, TensorDataset
        def make_loader(d, shuffle):
            return DataLoader(TensorDataset(
                torch.FloatTensor(d[self.config.NUMERICAL_FEATURES].values),
                torch.LongTensor(d[self.config.CATEGORICAL_FEATURES].values),
                torch.FloatTensor(d[self.config.CLICK_TARGET].values),
                torch.FloatTensor(d[self.config.LIKE_TARGET].values)
            ), batch_size=self.config.BATCH_SIZE, shuffle=shuffle)

        train_loader = make_loader(train_df, True)
        val_loader = make_loader(val_df, False)
        test_loader = make_loader(test_df, False)

        cardinalities = [self.prep.encoders[col].vocab_size for col in self.config.CATEGORICAL_FEATURES]

        self.logger.info("\n========== 开始精排模型训练 ==========")
        self.rank.train(train_loader, val_loader, cardinalities)

        artifact_manager = ModelArtifactManager(model_dir="models/current")
        artifact_manager.save_full_artifacts(
            system=self,
            cardinalities=cardinalities,
            metrics=None,
            version_type="full"
        )

        self.logger.info("✓ 全量训练模型产物已完整保存至 models/current")

        self.logger.info("\n========== 在测试集进行真实评估 ==========")
        metrics = self.rank.evaluate(test_loader)
        self.logger.info(
            f"🏆 最终不作弊成绩 -> Click AUC: {metrics['click_auc']:.4f}, Like AUC: {metrics['like_auc']:.4f}")

        # 【修复 2】全链路演示：彻底解决 set_index 崩溃报错
        self.logger.info("\n========== 演示: 全链路在线推理漏斗 ==========")
        test_user = test_df['user_id'].iloc[0]

        recalled_items = self.recall.recall(test_user, top_k=50)
        preranked_items = self.prerank.pre_rank(recalled_items, top_k=20)

        item_col = 'pid' if 'pid' in test_df.columns else 'category_id'
        item_metadata = test_df.drop_duplicates(subset=[item_col]).set_index(item_col).to_dict('index')

        item_features = {}
        for item in preranked_items:
            if item in item_metadata:
                row = item_metadata[item]
                num_feats = [row.get(col, 0) for col in self.config.NUMERICAL_FEATURES]
                cat_feats = [row.get(col, 1) for col in self.config.CATEGORICAL_FEATURES]
                item_features[item] = {'numerical': num_feats, 'categorical': cat_feats}

        fine_ranked = self.rank.fine_rank(preranked_items, item_features, top_k=10)
        final_feed = self.rerank.re_rank(fine_ranked, item_metadata)
        self.logger.info(f"🎯 用户 {test_user} 的最终 Feed 流: {[i for i, _ in final_feed]}")

        funnel_counts = [
            len(recalled_items),
            len(preranked_items),
            len(fine_ranked),
            len(final_feed)
        ]
        self._plot_funnel(funnel_counts)

        before_rerank_cats = []
        for item, _ in fine_ranked:
            meta = item_metadata.get(item, {})
            before_rerank_cats.append(meta.get('category_id', 'unknown'))
        after_rerank_cats = []
        for item, _ in final_feed:
            meta = item_metadata.get(item, {})
            after_rerank_cats.append(meta.get('category_id', 'unknown'))
        self._plot_rerank_comparison(before_rerank_cats, after_rerank_cats)

    def _plot_funnel(self, counts):
        stages = ['Recall\n(Top-50)', 'Pre-Rank\n(Top-20)', 'Fine-Rank\n(Top-10)', 'Re-Rank\n(Final)']
        fig, ax = plt.subplots(figsize=(10, 6))
        colors = ['#4C72B0', '#55A868', '#C44E52', '#8172B2']
        max_count = max(counts) if max(counts) > 0 else 1
        for i, (stage, count, color) in enumerate(zip(stages, counts, colors)):
            width = count / max_count
            left = (1 - width) / 2
            ax.barh(len(stages) - 1 - i, width, left=left, height=0.6,
                    color=color, edgecolor='white', linewidth=2)
            ax.text(0.5, len(stages) - 1 - i, f'{stage}\n{count} items',
                    ha='center', va='center', fontsize=12, fontweight='bold', color='white')
        ax.set_xlim(0, 1)
        ax.set_ylim(-0.5, len(stages) - 0.5)
        ax.axis('off')
        ax.set_title('Recommendation Pipeline Funnel', fontsize=16, fontweight='bold')
        plt.tight_layout()
        path = save_figure(fig, 'recommendation_funnel.png')
        self.logger.info(f"📊 推荐漏斗图已保存: {path}")

    def _plot_rerank_comparison(self, before_cats, after_cats):
        before_counts = Counter(before_cats)
        after_counts = Counter(after_cats)
        all_cats = sorted(set(list(before_counts.keys()) + list(after_counts.keys())))
        if not all_cats:
            return
        cat_labels = [str(c) for c in all_cats]
        before_vals = [before_counts.get(c, 0) for c in all_cats]
        after_vals = [after_counts.get(c, 0) for c in all_cats]
        x = np.arange(len(cat_labels))
        width = 0.35
        fig, ax = plt.subplots(figsize=(max(10, len(cat_labels) * 1.2), 6))
        ax.bar(x - width / 2, before_vals, width, label='Before Re-Rank', color='#4C72B0', alpha=0.8)
        ax.bar(x + width / 2, after_vals, width, label='After Re-Rank', color='#C44E52', alpha=0.8)
        ax.set_xlabel('Category ID')
        ax.set_ylabel('Count')
        ax.set_title('Category Distribution: Before vs After Re-Ranking')
        ax.set_xticks(x)
        ax.set_xticklabels(cat_labels, rotation=45, ha='right')
        ax.legend()
        ax.grid(True, alpha=0.3, axis='y')
        plt.tight_layout()
        path = save_figure(fig, 'rerank_category_comparison.png')
        self.logger.info(f"📊 重排前后类别分布对比图已保存: {path}")


if __name__ == "__main__":
    CompleteRecommendationSystem().run()