# models/model_artifacts.py
# -*- coding: utf-8 -*-

"""
模型产物管理模块

用于保存和加载推荐系统训练过程中产生的关键对象：
1. MMoE 精排模型参数
2. 类别编码器
3. 数值归一化器
4. 目标编码统计数据
5. 类别特征词表大小
6. 召回层 Item-CF 模型
7. 初排层统计特征

该模块主要服务于：
- 全量训练后的模型保存
- 微调训练前的模型恢复
- 模型版本管理与线上发布
"""

import os
import json
import pickle
import torch
from datetime import datetime


class ModelArtifactManager:
    def __init__(self, model_dir="models/current"):
        self.model_dir = model_dir
        os.makedirs(self.model_dir, exist_ok=True)

    def save_full_artifacts(
        self,
        system,
        cardinalities,
        metrics=None,
        version_type="full"
    ):
        """
        保存全量训练后的完整模型产物。

        参数：
            system: CompleteRecommendationSystem 实例
            cardinalities: 类别特征词表大小列表
            metrics: 模型评估指标
            version_type: 版本类型，full 或 finetune
        """

        # 1. 保存 MMoE 模型参数
        model_path = os.path.join(self.model_dir, "complete_mmoe_model.pth")
        torch.save(system.rank.model.state_dict(), model_path)

        # 2. 保存类别编码器
        with open(os.path.join(self.model_dir, "encoders.pkl"), "wb") as f:
            pickle.dump(system.prep.encoders, f)

        # 3. 保存数值归一化器
        with open(os.path.join(self.model_dir, "scaler.pkl"), "wb") as f:
            pickle.dump(system.prep.scaler, f)

        # 4. 保存目标编码统计来源
        with open(os.path.join(self.model_dir, "global_stats_df.pkl"), "wb") as f:
            pickle.dump(system.prep.global_stats_df, f)

        # 5. 保存类别特征 cardinalities
        with open(os.path.join(self.model_dir, "cardinalities.pkl"), "wb") as f:
            pickle.dump(cardinalities, f)

        # 6. 保存召回层 Item-CF 产物
        recall_artifacts = {
            "item_sim": system.recall.item_sim,
            "user_history": system.recall.user_history,
            "global_popular_items": system.recall.global_popular_items
        }
        with open(os.path.join(self.model_dir, "recall_model.pkl"), "wb") as f:
            pickle.dump(recall_artifacts, f)

        # 7. 保存初排统计特征
        with open(os.path.join(self.model_dir, "prerank_stats.pkl"), "wb") as f:
            pickle.dump(system.prerank.item_stats, f)

        # 8. 保存版本信息
        metadata = {
            "version_type": version_type,
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "model_path": model_path,
            "metrics": metrics or {}
        }

        with open(os.path.join(self.model_dir, "metadata.json"), "w", encoding="utf-8") as f:
            json.dump(metadata, f, ensure_ascii=False, indent=4)

        return model_path

    def save_finetuned_model(self, model, metrics=None):
        """
        保存微调后的候选模型。

        注意：
        微调阶段一般只更新 MMoE 精排模型参数，
        不重新保存 encoder、scaler、global_stats_df。
        """

        candidate_path = os.path.join(self.model_dir, "complete_mmoe_model_finetuned.pth")
        torch.save(model.state_dict(), candidate_path)

        metadata = {
            "version_type": "finetune",
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "candidate_model_path": candidate_path,
            "metrics": metrics or {}
        }

        with open(os.path.join(self.model_dir, "finetune_metadata.json"), "w", encoding="utf-8") as f:
            json.dump(metadata, f, ensure_ascii=False, indent=4)

        return candidate_path

    def load_pickle(self, filename):
        path = os.path.join(self.model_dir, filename)
        with open(path, "rb") as f:
            return pickle.load(f)

    def load_cardinalities(self):
        return self.load_pickle("cardinalities.pkl")

    def load_encoders(self):
        return self.load_pickle("encoders.pkl")

    def load_scaler(self):
        return self.load_pickle("scaler.pkl")

    def load_global_stats_df(self):
        return self.load_pickle("global_stats_df.pkl")

    def load_recall_artifacts(self):
        return self.load_pickle("recall_model.pkl")

    def load_prerank_stats(self):
        return self.load_pickle("prerank_stats.pkl")