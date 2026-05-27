# fine_tune.py
# -*- coding: utf-8 -*-

"""
推荐系统微调脚本

功能：
1. 加载全量训练保存的模型产物
2. 读取最近一小段时间的数据
3. 复用历史 encoder、scaler、目标编码统计
4. 加载已经训练好的 MMoE 模型
5. 使用小学习率继续训练少量 epoch
6. 保存微调后的候选模型

使用示例：
python fine_tune.py --recent_data dataset/recent_interaction.csv --epochs 2
"""

import os
import copy
import argparse
import torch
import torch.nn.functional as F
import pandas as pd
from torch.utils.data import DataLoader, TensorDataset
from sklearn.metrics import roc_auc_score

from complete_recommendation_system import (
    Config,
    setup_logger,
    DataPreprocessor,
    FineRanking,
    MMoEModel,
    focal_loss,
    SafeLabelEncoder
)

from models.model_artifacts import ModelArtifactManager


class FineTuneRecommendationSystem:
    def __init__(self, model_dir="models/current"):
        self.config = Config()
        self.logger, _ = setup_logger(log_name="fine_tune_system")
        self.model_dir = model_dir

        self.prep = DataPreprocessor(self.config, self.logger)
        self.rank = FineRanking(self.config, self.logger)

        self.artifact_manager = ModelArtifactManager(model_dir=self.model_dir)

    def load_artifacts(self):
        """
        加载全量训练阶段保存的所有必要产物。

        微调阶段必须复用这些对象，不能重新 fit：
        1. encoders
        2. scaler
        3. global_stats_df
        4. cardinalities
        """

        self.prep.encoders = self.artifact_manager.load_encoders()
        self.prep.scaler = self.artifact_manager.load_scaler()
        self.prep.global_stats_df = self.artifact_manager.load_global_stats_df()
        self.cardinalities = self.artifact_manager.load_cardinalities()

        self.rank.model = MMoEModel(
            num_numerical=len(self.config.NUMERICAL_FEATURES),
            num_categorical=len(self.config.CATEGORICAL_FEATURES),
            cardinalities=self.cardinalities
        )

        model_path = os.path.join(self.model_dir, "complete_mmoe_model.pth")
        self.rank.model.load_state_dict(
            torch.load(model_path, map_location=self.config.DEVICE)
        )
        self.rank.model.to(self.config.DEVICE)

        self.logger.info("✓ 已加载历史模型、编码器、归一化器、目标编码统计和 cardinalities")

    def prepare_recent_data(self, recent_df):
        """
        处理最近一小段时间的数据。

        注意：
        微调数据不能重新 fit encoder 和 scaler，
        也不能直接使用自身标签重新生成目标编码统计，
        否则会造成训练和线上推理输入空间不一致，甚至引入数据泄露。
        """

        recent_df = self.prep.clean_data(recent_df)
        recent_df = self.prep.create_cross_features(recent_df)

        n = len(recent_df)
        if n < 100:
            raise ValueError("微调数据量过少，建议至少提供 100 条以上近期样本。")

        train_end = int(n * 0.8)

        ft_train = recent_df.iloc[:train_end].copy()
        ft_val = recent_df.iloc[train_end:].copy()

        # 目标编码使用历史全量训练统计，不使用近期数据自身统计
        ft_train = self.prep.transform_smoothed_features(ft_train)
        ft_val = self.prep.transform_smoothed_features(ft_val)

        # 类别编码和归一化只 transform，不 fit
        ft_train = self.prep.transform_encoders_scalers(ft_train)
        ft_val = self.prep.transform_encoders_scalers(ft_val)

        return ft_train, ft_val

    def make_loader(self, df, shuffle=True):
        return DataLoader(
            TensorDataset(
                torch.FloatTensor(df[self.config.NUMERICAL_FEATURES].values),
                torch.LongTensor(df[self.config.CATEGORICAL_FEATURES].values),
                torch.FloatTensor(df[self.config.CLICK_TARGET].values),
                torch.FloatTensor(df[self.config.LIKE_TARGET].values)
            ),
            batch_size=self.config.BATCH_SIZE,
            shuffle=shuffle
        )

    def evaluate_recent(self, data_loader):
        self.rank.model.eval()

        all_click_pred = []
        all_like_pred = []
        all_click_y = []
        all_like_y = []

        with torch.no_grad():
            for num, cat, click_y, like_y in data_loader:
                num = num.to(self.config.DEVICE)
                cat = cat.to(self.config.DEVICE)

                pred_click, pred_like = self.rank.model(num, cat)

                all_click_pred.extend(pred_click.cpu().numpy())
                all_like_pred.extend(pred_like.cpu().numpy())
                all_click_y.extend(click_y.numpy())
                all_like_y.extend(like_y.numpy())

        click_auc = (
            roc_auc_score(all_click_y, all_click_pred)
            if len(set(all_click_y)) > 1
            else 0.5
        )

        like_auc = (
            roc_auc_score(all_like_y, all_like_pred)
            if len(set(all_like_y)) > 1
            else 0.5
        )

        combined_auc = 0.5 * click_auc + 0.5 * like_auc

        return {
            "click_auc": float(click_auc),
            "like_auc": float(like_auc),
            "combined_auc": float(combined_auc)
        }

    def fine_tune_model(self, train_loader, val_loader, epochs=2, learning_rate=1e-4):
        """
        微调 MMoE 精排模型。

        微调原则：
        1. 学习率小于全量训练
        2. epoch 数较少
        3. 使用验证集选择最佳模型
        4. 使用梯度裁剪防止模型震荡
        """

        model = self.rank.model
        optimizer = torch.optim.Adam(
            model.parameters(),
            lr=learning_rate,
            weight_decay=self.config.WEIGHT_DECAY
        )

        best_auc = -1.0
        best_state_dict = copy.deepcopy(model.state_dict())

        for epoch in range(epochs):
            model.train()
            total_loss = 0.0

            for num, cat, click_y, like_y in train_loader:
                num = num.to(self.config.DEVICE)
                cat = cat.to(self.config.DEVICE)
                click_y = click_y.to(self.config.DEVICE)
                like_y = like_y.to(self.config.DEVICE)

                optimizer.zero_grad()

                pred_click, pred_like = model(num, cat)

                click_loss = F.binary_cross_entropy(pred_click, click_y)
                like_loss = focal_loss(pred_like, like_y, alpha=0.975)

                loss = (
                    self.config.CLICK_LOSS_WEIGHT * click_loss
                    + self.config.LIKE_LOSS_WEIGHT * like_loss
                )

                loss.backward()

                torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=5.0)

                optimizer.step()

                total_loss += loss.item()

            val_metrics = self.evaluate_recent(val_loader)
            avg_loss = total_loss / max(len(train_loader), 1)

            self.logger.info(
                f"FineTune Epoch {epoch + 1}/{epochs} - "
                f"Loss: {avg_loss:.4f}, "
                f"Click AUC: {val_metrics['click_auc']:.4f}, "
                f"Like AUC: {val_metrics['like_auc']:.4f}, "
                f"Combined AUC: {val_metrics['combined_auc']:.4f}"
            )

            if val_metrics["combined_auc"] > best_auc:
                best_auc = val_metrics["combined_auc"]
                best_state_dict = copy.deepcopy(model.state_dict())

        model.load_state_dict(best_state_dict)

        final_metrics = self.evaluate_recent(val_loader)
        return final_metrics

    def run(self, recent_data_path, epochs=2, learning_rate=1e-4):
        self.load_artifacts()

        recent_df = pd.read_csv(recent_data_path)

        time_col = next(
            (c for c in ["p_date", "exposed_time", "timestamp"] if c in recent_df.columns),
            None
        )

        if time_col:
            recent_df = recent_df.sort_values(time_col).reset_index(drop=True)
            self.logger.info(f"✓ 微调数据已按 {time_col} 排序")

        ft_train, ft_val = self.prepare_recent_data(recent_df)

        train_loader = self.make_loader(ft_train, shuffle=True)
        val_loader = self.make_loader(ft_val, shuffle=False)

        metrics = self.fine_tune_model(
            train_loader=train_loader,
            val_loader=val_loader,
            epochs=epochs,
            learning_rate=learning_rate
        )

        candidate_path = self.artifact_manager.save_finetuned_model(
            self.rank.model,
            metrics=metrics
        )

        self.logger.info(f"✓ 微调完成，候选模型已保存: {candidate_path}")
        self.logger.info(f"✓ 微调验证指标: {metrics}")

        return metrics


def parse_args():
    parser = argparse.ArgumentParser(description="推荐系统 MMoE 微调脚本")

    parser.add_argument(
        "--recent_data",
        type=str,
        required=True,
        help="最近一小段时间的数据路径，例如 dataset/recent_interaction.csv"
    )

    parser.add_argument(
        "--model_dir",
        type=str,
        default="models/current",
        help="模型产物目录"
    )

    parser.add_argument(
        "--epochs",
        type=int,
        default=2,
        help="微调 epoch 数"
    )

    parser.add_argument(
        "--learning_rate",
        type=float,
        default=1e-4,
        help="微调学习率"
    )

    return parser.parse_args()


if __name__ == "__main__":
    system = FineTuneRecommendationSystem(model_dir="models/current")

    system.run(
        recent_data_path="dataset/recent_interaction.csv",
        epochs=2,
        learning_rate=1e-4
    )