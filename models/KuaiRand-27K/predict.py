"""使用训练好的模型进行推理：单条预测 / 批量预测 / Top-K 推荐."""

import os
import sys
from pathlib import Path

project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

import torch
import numpy as np
import pandas as pd
import pickle

from src.model.neumf import KuaiShouNeuMF
from src.data.preprocess import load_and_merge_logs, load_and_merge_video_features
from src.data.preprocess import temporal_split, preprocess_features


class Predictor:
    """加载训练好的模型，提供推理接口."""

    def __init__(self, checkpoint_dir="checkpoints", processed_dir="data/processed",
                 device=None):
        # 加载特征信息和编码器
        with open(os.path.join(processed_dir, "feature_info.pkl"), "rb") as f:
            self.feature_info = pickle.load(f)
        with open(os.path.join(processed_dir, "encoders.pkl"), "rb") as f:
            self.encoders = pickle.load(f)

        # 设备
        if device is None:
            device = "cuda" if torch.cuda.is_available() else "cpu"
        self.device = torch.device(device)

        # 加载 checkpoint
        ckpt_path = os.path.join(checkpoint_dir, "best_model.pt")
        checkpoint = torch.load(ckpt_path, map_location=self.device, weights_only=True)
        state_dict = checkpoint["model_state_dict"]

        # 从 checkpoint 推断模型结构
        embed_dim = state_dict["user_embedding.weight"].shape[1]
        num_users, _ = state_dict["user_embedding.weight"].shape
        num_videos, _ = state_dict["video_embedding.weight"].shape
        user_feat_hidden = state_dict["user_feat_net.0.bias"].shape[0]
        user_feat_dim = state_dict["user_feat_net.0.weight"].shape[1]
        video_feat_hidden = state_dict["video_feat_net.0.bias"].shape[0]
        video_feat_dim = state_dict["video_feat_net.0.weight"].shape[1]

        # 检测 task_names
        task_names = []
        for key in state_dict:
            if key.startswith("task_heads.") and key.endswith(".weight"):
                task_names.append(key.split(".")[1])
        self.task_names = task_names

        # 推断 mlp_dims 和是否使用 BatchNorm
        # 旧架构: mlp.0(Linear), mlp.1(ReLU), mlp.2(Dropout), mlp.3(Linear), ...
        # 新架构: mlp.0(Linear), mlp.1(BN), mlp.2(ReLU), mlp.3(Dropout), mlp.4(Linear), ...
        mlp_dims = []
        use_bn = False
        i = 0
        while f"mlp.{i}.weight" in state_dict:
            mlp_dims.append(state_dict[f"mlp.{i}.weight"].shape[0])
            # 检测下一层是 BN 还是 ReLU（旧架构跳过 ReLU/Dropout，新架构多一层 BN）
            next_i = i + 1
            if f"mlp.{next_i}.weight" in state_dict:
                # Linear → Linear = 旧架构 (中间夹 ReLU+Dropout，无权重)
                # Linear → BN → ... = 新架构 (BN 有权重)
                pass  # 无法简单判断，试另一种方式
            i = next_i

        # 用 state_dict 中 mlp 的 Linear 层直接判断
        mlp_weight_keys = sorted([k for k in state_dict
                                   if k.startswith("mlp.") and k.endswith(".weight")
                                   and "running" not in k and "num_batches" not in k])
        mlp_bias_keys = sorted([k for k in state_dict
                                 if k.startswith("mlp.") and k.endswith(".bias")
                                 and "running" not in k and "num_batches" not in k])
        # Filter to only Linear layers (not BN which has weight/bias too)
        mlp_linear_weights = [k for k in mlp_weight_keys
                              if k.split(".")[1].isdigit()]
        mlp_dims = [state_dict[k].shape[0] for k in mlp_linear_weights]

        # 检测是否有 BN: 存在 mlp.X.running_mean 即表示有 BN
        use_bn = any("running_mean" in k for k in state_dict if k.startswith("mlp."))

        # 检测是否有 DIN
        use_din = any("din." in k for k in state_dict)
        max_seq_len = self.feature_info.get("max_seq_len", 20)
        din_hidden = 32

        self.model = KuaiShouNeuMF(
            num_users=num_users,
            num_videos=num_videos,
            user_feat_dim=user_feat_dim,
            video_feat_dim=video_feat_dim,
            embed_dim=embed_dim,
            user_feat_hidden=user_feat_hidden,
            video_feat_hidden=video_feat_hidden,
            mlp_dims=mlp_dims,
            task_names=task_names,
            use_bn=use_bn,
            use_din=use_din,
            max_seq_len=max_seq_len,
            din_hidden=din_hidden,
        )

        self.model.load_state_dict(state_dict)
        self.model.to(self.device)
        self.model.eval()

        print(f"模型已加载 (epoch {checkpoint.get('epoch', '?')}, "
              f"val_auc={checkpoint.get('val_auc', 0):.4f}), device={self.device}")
        print(f"  架构: embed={embed_dim}, mlp={mlp_dims}, "
              f"tasks={task_names}, bn={use_bn}, din={use_din}")
        print(f"  user_feat={user_feat_dim}, video_feat={video_feat_dim}")

    @torch.no_grad()
    def predict(self, user_ids, video_ids, user_features, video_features,
                history_video_ids=None, history_mask=None):
        """批量预测，返回 dict: {task_name: np.ndarray of probabilities}."""
        user_ids_t = torch.tensor(user_ids, dtype=torch.long, device=self.device)
        video_ids_t = torch.tensor(video_ids, dtype=torch.long, device=self.device)
        user_feats_t = torch.tensor(user_features, dtype=torch.float, device=self.device)
        video_feats_t = torch.tensor(video_features, dtype=torch.float, device=self.device)

        kwargs = {}
        if history_video_ids is not None:
            kwargs["history_video_ids"] = torch.tensor(history_video_ids, dtype=torch.long,
                                                       device=self.device)
            kwargs["history_mask"] = torch.tensor(history_mask, dtype=torch.float,
                                                  device=self.device)

        outputs = self.model(user_ids_t, video_ids_t, user_feats_t, video_feats_t, **kwargs)
        return {k: v.cpu().numpy().flatten() for k, v in outputs.items()}

    @torch.no_grad()
    def predict_single(self, user_id, video_id):
        """单条预测：输入原始 user_id / video_id 字符串，返回各任务概率."""
        uid = self.encoders["user_le"].transform([str(user_id)])[0]
        vid = self.encoders["video_le"].transform([str(video_id)])[0]

        # 构造特征向量（使用全局均值填充）
        user_feat = np.zeros(self.feature_info["user_feat_dim"], dtype=np.float32)
        video_feat = np.zeros(self.feature_info["video_feat_dim"], dtype=np.float32)

        # 用训练集的均值或 0 填充（简单方案）
        result = self.predict([uid], [vid], [user_feat], [video_feat])
        return {k: float(v[0]) for k, v in result.items()}

    @torch.no_grad()
    def recommend(self, user_id, candidate_video_ids=None, top_k=10,
                  num_neg_samples=500, score_task="click"):
        """为指定用户推荐 Top-K 视频。

        若未提供 candidate_video_ids，则随机抽取 neg_samples 个视频，
        加上当前用户有过交互的正样本一起排序。
        """
        uid = self.encoders["user_le"].transform([str(user_id)])[0]

        # 构造用户特征
        user_feat = np.zeros(self.feature_info["user_feat_dim"], dtype=np.float32)

        # 候选视频
        if candidate_video_ids is None:
            all_vids = list(range(self.feature_info["num_videos"]))
            rng = np.random.default_rng(42)
            candidates = rng.choice(all_vids, size=min(num_neg_samples, len(all_vids)),
                                    replace=False).tolist()
        else:
            candidates = []
            for vid in candidate_video_ids:
                try:
                    candidates.append(
                        self.encoders["video_le"].transform([str(vid)])[0])
                except ValueError:
                    pass

        if not candidates:
            return []

        # 构造视频特征
        video_feats = np.zeros((len(candidates), self.feature_info["video_feat_dim"]),
                               dtype=np.float32)
        user_feats = np.tile(user_feat, (len(candidates), 1))

        user_ids = np.full(len(candidates), uid, dtype=np.int64)
        video_ids = np.array(candidates, dtype=np.int64)

        result = self.predict(user_ids, video_ids, user_feats, video_feats)
        scores = result[score_task]
        ranked = sorted(zip(candidates, scores), key=lambda x: x[1], reverse=True)

        # 将编码后的 video_id 映射回原始 ID
        inv_map = {i: vid for i, vid in enumerate(self.encoders["video_le"].classes_)}
        top = [(inv_map.get(vid, str(vid)), float(score))
               for vid, score in ranked[:top_k]]
        return top


def main():
    predictor = Predictor()

    # ---- 例1: 单条预测 ----
    print("\n" + "=" * 50)
    print("例1: 单条预测")
    print("=" * 50)

    # 加载测试数据取几条样本
    test_df = pd.read_pickle("data/processed/test.pkl")
    row = test_df.iloc[0]
    feature_info = predictor.feature_info

    uid = int(row["user_id_encoded"])
    vid = int(row["video_id_encoded"])
    ufeat = row[feature_info["user_feat_cols"]].values.astype(np.float32)
    vfeat = row[feature_info["video_feat_cols"]].values.astype(np.float32)

    probs = predictor.predict([uid], [vid], [ufeat], [vfeat])
    print(f"真实标签: is_click={row['is_click']}")
    for task, prob in probs.items():
        print(f"  预测 {task}: {prob[0]:.4f}")

    # ---- 例2: 批量预测 ----
    print("\n" + "=" * 50)
    print("例2: 批量预测 (前 100 条)")
    print("=" * 50)

    batch = test_df.head(100)
    uids = batch["user_id_encoded"].values.astype(np.int64)
    vids = batch["video_id_encoded"].values.astype(np.int64)
    ufeats = batch[feature_info["user_feat_cols"]].values.astype(np.float32)
    vfeats = batch[feature_info["video_feat_cols"]].values.astype(np.float32)

    probs = predictor.predict(uids, vids, ufeats, vfeats)
    click_preds = probs.get("click", probs[list(probs.keys())[0]])
    labels = batch["is_click"].values
    from sklearn.metrics import roc_auc_score
    auc = roc_auc_score(labels, click_preds)
    print(f"批量100条 click AUC: {auc:.4f}")

    # ---- 例3: Top-K 推荐 ----
    print("\n" + "=" * 50)
    print("例3: Top-10 推荐")
    print("=" * 50)

    recs = predictor.recommend(user_id=test_df.iloc[0]["user_id"],
                               top_k=10)
    for rank, (vid, score) in enumerate(recs, 1):
        print(f"  {rank}. video_id={vid}, score={score:.4f}")


if __name__ == "__main__":
    main()
