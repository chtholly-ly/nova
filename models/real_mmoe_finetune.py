#!/usr/bin/env python
"""Run a real small-batch MMoE fine-tune pass for the training worker."""

from __future__ import annotations

import copy
import math
import sys
import time
import types
import importlib.util
from pathlib import Path
from typing import Any

import pandas as pd


ROOT = Path(__file__).resolve().parent
MMOE_DIR = ROOT / "MMoE"
MMOE_CURRENT_DIR = MMOE_DIR / "models" / "current"


class SilentLogger:
    def info(self, *_args, **_kwargs):
        return None

    def warning(self, *_args, **_kwargs):
        return None

    def error(self, *_args, **_kwargs):
        return None


def fine_tune_mmoe_rows(
    rows: list[dict[str, str]],
    task_id: str,
    epochs: int = 2,
    learning_rate: float = 5e-4,
    batch_size: int = 16,
    validation_rows: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """使用 Flink 产出的样本微调当前 MMoE 模型，并返回真实训练指标。

    这个函数是 Python 全量训练/增量训练里最核心的一步：
    1. 加载 MMoE 代码、配置、预处理器和当前 checkpoint。
    2. 将 Flink 的 sample_line 字典转换成模型可训练的数值/类别特征。
    3. 构造 PyTorch DataLoader，按 epoch 执行前向传播、损失计算、反向传播。
    4. 在验证集上计算 val_loss、click_auc、like_auc 和综合 auc。
    5. 保存本次训练得到的 checkpoint，并把指标返回给 worker 写入 Redis。
    """
    # 样本太少时 AUC、loss 和训练切分都没有意义，直接阻止训练。
    if len(rows) < 4:
        raise ValueError("MMoE fine-tune requires at least 4 rows")

    # 1. 动态加载 MMoE 工程里的依赖和类。
    imports = _load_mmoe_imports()
    torch = imports["torch"]
    F = imports["F"]
    DataLoader = imports["DataLoader"]
    TensorDataset = imports["TensorDataset"]
    tqdm = imports["tqdm"]
    roc_auc_score = imports["roc_auc_score"]
    Config = imports["Config"]
    SafeLabelEncoder = imports["SafeLabelEncoder"]
    DataPreprocessor = imports["DataPreprocessor"]
    MMoEModel = imports["MMoEModel"]
    focal_loss = imports["focal_loss"]
    ModelArtifactManager = imports["ModelArtifactManager"]

    # 2. 构造训练配置。
    # 当前演示环境使用 CPU，并限制 PyTorch 线程数，避免本机运行时占满资源。
    torch.set_num_threads(1)
    config = Config()
    config.DEVICE = "cpu"
    config.BATCH_SIZE = max(2, min(batch_size, len(rows)))
    setattr(sys.modules.get("__main__"), "SafeLabelEncoder", SafeLabelEncoder)

    # 3. 加载离线训练阶段保存的特征工程产物。
    # encoders: 类别特征编码器；scaler: 数值特征归一化器；
    # global_stats_df: 平滑统计特征；cardinalities: embedding 输入维度。
    prep = DataPreprocessor(config, SilentLogger())
    artifacts = ModelArtifactManager(model_dir=str(MMOE_CURRENT_DIR))
    prep.encoders = artifacts.load_encoders()
    prep.scaler = artifacts.load_scaler()
    prep.global_stats_df = artifacts.load_global_stats_df()
    cardinalities = artifacts.load_cardinalities()

    # 4. 创建 MMoE 模型结构，并加载当前线上/当前版本 checkpoint。
    # 这里不是从零训练，而是在已有模型权重基础上继续 fine-tune。
    model = MMoEModel(
        num_numerical=len(config.NUMERICAL_FEATURES),
        num_categorical=len(config.CATEGORICAL_FEATURES),
        cardinalities=cardinalities,
    )
    model_path = MMOE_CURRENT_DIR / "complete_mmoe_model.pth"
    model.load_state_dict(torch.load(str(model_path), map_location="cpu"))
    model.to(config.DEVICE)

    # 5. 将 Flink 传来的字典样本转成 DataFrame，并执行和训练时一致的清洗、交叉特征、
    # 平滑特征、LabelEncoder、Scaler 等处理。
    train_df = _prepare_dataframe(rows, config, prep)
    if validation_rows:
        # 全量训练链路中，Flink 已经生成了独立的测试/验证样本，就直接使用它。
        val_df = _prepare_dataframe(validation_rows, config, prep)
    else:
        # 增量训练链路可能只传一批样本，这里按 8:2 从当前批次中切出验证集。
        split_at = max(2, min(len(train_df) - 1, int(len(train_df) * 0.8)))
        val_df = train_df.iloc[split_at:].copy()
        train_df = train_df.iloc[:split_at].copy()
        if val_df.empty:
            val_df = train_df.tail(1).copy()

    # 6. 构造 PyTorch DataLoader。
    # numerical 输入给数值特征塔，categorical 输入给 embedding 层；
    # click_y 和 like_y 分别是点击任务、点赞任务两个 label。
    train_loader = _make_loader(torch, DataLoader, TensorDataset, train_df, config, shuffle=True)
    val_loader = _make_loader(torch, DataLoader, TensorDataset, val_df, config, shuffle=False)

    # 7. 初始化优化器和最优模型缓存。
    # best_state 按验证集 AUC 保存最佳 epoch 的权重，避免最后一轮过拟合。
    optimizer = torch.optim.Adam(model.parameters(), lr=learning_rate, weight_decay=config.WEIGHT_DECAY)
    best_state = copy.deepcopy(model.state_dict())
    best_auc = -math.inf
    history = []

    # 8. 正式训练循环：每个 epoch 都会完整遍历训练样本。
    for epoch in range(1, epochs + 1):
        model.train()
        total_loss = 0.0
        batches = 0
        progress = tqdm(
            train_loader,
            desc=f"[MMOE] Epoch {epoch}/{epochs}",
            ncols=100,
            leave=True,
        )
        for numerical, categorical, click_y, like_y in progress:
            # 将一个 batch 的数值特征、类别特征和两个 label 放到计算设备上。
            numerical = numerical.to(config.DEVICE)
            categorical = categorical.to(config.DEVICE)
            click_y = click_y.to(config.DEVICE)
            like_y = like_y.to(config.DEVICE)

            # 梯度清零 -> 前向传播。
            # MMoE 会同时输出点击任务预测 pred_click 和点赞任务预测 pred_like。
            optimizer.zero_grad()
            pred_click, pred_like = model(numerical, categorical)

            # 多任务损失：
            # 点击任务使用 BCE；点赞任务使用 focal loss，缓解正负样本不均衡。
            click_loss = F.binary_cross_entropy(pred_click, click_y)
            like_loss = focal_loss(pred_like, like_y, alpha=0.975)

            # 按配置中的权重合并两个任务的 loss，形成最终反向传播目标。
            loss = config.CLICK_LOSS_WEIGHT * click_loss + config.LIKE_LOSS_WEIGHT * like_loss
            loss.backward()

            # 梯度裁剪避免小批量训练时梯度过大导致模型不稳定。
            torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=5.0)
            optimizer.step()

            total_loss += float(loss.item())
            batches += 1
            progress.set_postfix(loss=f"{total_loss / max(batches, 1):.4f}")

        # 9. 每个 epoch 结束后，在验证集上评估 loss 和 AUC。
        metrics = _evaluate(torch, F, focal_loss, roc_auc_score, model, val_loader, config)
        train_loss = total_loss / max(batches, 1)
        item = {
            "epoch": epoch,
            "trainLoss": round(train_loss, 6),
            "valLoss": round(metrics["valLoss"], 6),
            "clickAuc": round(metrics["clickAuc"], 6),
            "likeAuc": round(metrics["likeAuc"], 6),
            "auc": round(metrics["auc"], 6),
        }
        history.append(item)

        # 10. 如果当前 epoch 的综合 AUC 更好，就保存这一轮权重。
        if metrics["auc"] > best_auc:
            best_auc = metrics["auc"]
            best_state = copy.deepcopy(model.state_dict())

    # 11. 恢复最佳 epoch 的模型权重，并保存成本次训练的新 checkpoint。
    model.load_state_dict(best_state)
    checkpoint_dir = ROOT / "runtime" / "mmoe"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = checkpoint_dir / f"{_safe_task_id(task_id)}-{int(time.time())}.pth"
    torch.save(model.state_dict(), checkpoint_path)

    # 12. 返回训练摘要。worker 会把这些指标写入 Redis，终端也会打印出来。
    final = history[-1]
    return {
        "model": "mmoe",
        "trainRows": len(train_df),
        "valRows": len(val_df),
        "checkpoint": str(checkpoint_path),
        "history": history,
        "finalLoss": final["trainLoss"],
        "finalValLoss": final["valLoss"],
        "finalAuc": final["auc"],
        "finalClickAuc": final["clickAuc"],
        "finalLikeAuc": final["likeAuc"],
    }


_PREDICTOR_CACHE: dict[str, Any] = {}


def predict_mmoe_rows(rows: list[dict[str, Any]], model_dir: str | None = None) -> list[dict[str, Any]]:
    """Score online prediction rows with the saved MMoE model."""
    if not rows:
        return []

    imports = _load_mmoe_imports()
    torch = imports["torch"]
    Config = imports["Config"]
    SafeLabelEncoder = imports["SafeLabelEncoder"]
    DataPreprocessor = imports["DataPreprocessor"]
    MMoEModel = imports["MMoEModel"]
    ModelArtifactManager = imports["ModelArtifactManager"]

    torch.set_num_threads(1)
    setattr(sys.modules.get("__main__"), "SafeLabelEncoder", SafeLabelEncoder)

    effective_model_dir = Path(model_dir) if model_dir else MMOE_CURRENT_DIR
    cache_key = str(effective_model_dir.resolve())
    cached = _PREDICTOR_CACHE.get(cache_key)
    if cached is None:
        config = Config()
        config.DEVICE = "cpu"
        prep = DataPreprocessor(config, SilentLogger())
        artifacts = ModelArtifactManager(model_dir=str(effective_model_dir))
        prep.encoders = artifacts.load_encoders()
        prep.scaler = artifacts.load_scaler()
        prep.global_stats_df = artifacts.load_global_stats_df()
        cardinalities = artifacts.load_cardinalities()

        model = MMoEModel(
            num_numerical=len(config.NUMERICAL_FEATURES),
            num_categorical=len(config.CATEGORICAL_FEATURES),
            cardinalities=cardinalities,
        )
        model_path = effective_model_dir / "complete_mmoe_model.pth"
        model.load_state_dict(torch.load(str(model_path), map_location="cpu"))
        model.to(config.DEVICE)
        model.eval()
        cached = {"config": config, "prep": prep, "model": model}
        _PREDICTOR_CACHE[cache_key] = cached

    config = cached["config"]
    prep = cached["prep"]
    model = cached["model"]
    prepared = _prepare_prediction_dataframe(rows, config, prep)
    if prepared.empty:
        return []

    with torch.no_grad():
        numerical = torch.FloatTensor(prepared[config.NUMERICAL_FEATURES].values).to(config.DEVICE)
        categorical = torch.LongTensor(prepared[config.CATEGORICAL_FEATURES].values).to(config.DEVICE)
        click_pred, like_pred = model(numerical, categorical)

    click_scores = click_pred.cpu().numpy().tolist()
    like_scores = like_pred.cpu().numpy().tolist()
    results = []
    for row, click_score, like_score in zip(rows, click_scores, like_scores):
        final_score = 0.6 * float(click_score) + 0.4 * float(like_score)
        results.append({
            "pid": _safe_number(row.get("pid")),
            "clickScore": round(float(click_score), 6),
            "likeScore": round(float(like_score), 6),
            "finalScore": round(final_score, 6),
            "source": "python-mmoe-model",
        })
    return results


def _load_mmoe_imports() -> dict[str, Any]:
    if str(MMOE_DIR) not in sys.path:
        sys.path.insert(0, str(MMOE_DIR))
    _install_optional_stubs()
    import torch
    import torch.nn.functional as F
    from sklearn.metrics import roc_auc_score
    from tqdm import tqdm
    from torch.utils.data import DataLoader, TensorDataset
    from complete_recommendation_system import Config, DataPreprocessor, MMoEModel, SafeLabelEncoder, focal_loss
    from models.model_artifacts import ModelArtifactManager

    return {
        "torch": torch,
        "F": F,
        "DataLoader": DataLoader,
        "TensorDataset": TensorDataset,
        "tqdm": tqdm,
        "roc_auc_score": roc_auc_score,
        "Config": Config,
        "SafeLabelEncoder": SafeLabelEncoder,
        "DataPreprocessor": DataPreprocessor,
        "MMoEModel": MMoEModel,
        "focal_loss": focal_loss,
        "ModelArtifactManager": ModelArtifactManager,
    }


def _install_optional_stubs() -> None:
    if importlib.util.find_spec("tqdm") is None and "tqdm" not in sys.modules:
        tqdm_module = types.ModuleType("tqdm")

        def tqdm(iterable=None, *args, **kwargs):
            return iterable if iterable is not None else []

        tqdm_module.tqdm = tqdm
        sys.modules["tqdm"] = tqdm_module


def _prepare_dataframe(rows: list[dict[str, str]], config: Any, prep: Any) -> pd.DataFrame:
    df = pd.DataFrame(rows).copy()
    df = df.drop(columns=[col for col in df.columns if col.startswith("_")], errors="ignore")

    for col in ["click", "cvm_like", "comment", "follow", "collect", "forward", "hate"]:
        if col in df.columns:
            df[col] = df[col].map(_bool_to_int).astype(float)

    numeric_cols = set(config.NUMERICAL_FEATURES) | {
        "watch_time",
        "duration",
        "author_fans_count",
        "age",
        "mod_price",
        "p_hour",
        "category_level",
    }
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    for required in [config.CLICK_TARGET, config.LIKE_TARGET]:
        if required not in df.columns:
            df[required] = 0.0

    df = prep.clean_data(df)
    if len(df) < 4:
        raise ValueError("MMoE fine-tune data became too small after cleaning")
    df = prep.create_cross_features(df)
    df = prep.transform_smoothed_features(df)
    df = prep.transform_encoders_scalers(df)
    return df


def _prepare_prediction_dataframe(rows: list[dict[str, Any]], config: Any, prep: Any) -> pd.DataFrame:
    df = pd.DataFrame(rows).copy()
    df = df.drop(columns=[col for col in df.columns if col.startswith("_")], errors="ignore")

    for col in ["click", "cvm_like", "comment", "follow", "collect", "forward", "hate"]:
        if col not in df.columns:
            df[col] = 0
        df[col] = df[col].map(_bool_to_int).astype(float)

    numeric_cols = set(config.NUMERICAL_FEATURES) | {
        "watch_time",
        "duration",
        "author_fans_count",
        "age",
        "mod_price",
        "p_hour",
        "category_level",
    }
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    for required in [config.CLICK_TARGET, config.LIKE_TARGET]:
        if required not in df.columns:
            df[required] = 0.0

    df = prep.clean_data(df)
    df = prep.create_cross_features(df)
    df = prep.transform_smoothed_features(df)
    df = prep.transform_encoders_scalers(df)
    return df


def _make_loader(torch, DataLoader, TensorDataset, df: pd.DataFrame, config: Any, shuffle: bool):
    return DataLoader(
        TensorDataset(
            torch.FloatTensor(df[config.NUMERICAL_FEATURES].values),
            torch.LongTensor(df[config.CATEGORICAL_FEATURES].values),
            torch.FloatTensor(df[config.CLICK_TARGET].values),
            torch.FloatTensor(df[config.LIKE_TARGET].values),
        ),
        batch_size=config.BATCH_SIZE,
        shuffle=shuffle,
    )


def _evaluate(torch, F, focal_loss, roc_auc_score, model, loader, config: Any) -> dict[str, float]:
    model.eval()
    total_loss = 0.0
    batches = 0
    click_pred = []
    like_pred = []
    click_y_all = []
    like_y_all = []
    with torch.no_grad():
        for numerical, categorical, click_y, like_y in loader:
            numerical = numerical.to(config.DEVICE)
            categorical = categorical.to(config.DEVICE)
            click_y_device = click_y.to(config.DEVICE)
            like_y_device = like_y.to(config.DEVICE)
            pred_click, pred_like = model(numerical, categorical)
            click_loss = F.binary_cross_entropy(pred_click, click_y_device)
            like_loss = focal_loss(pred_like, like_y_device, alpha=0.975)
            loss = config.CLICK_LOSS_WEIGHT * click_loss + config.LIKE_LOSS_WEIGHT * like_loss
            total_loss += float(loss.item())
            batches += 1
            click_pred.extend(pred_click.cpu().numpy().tolist())
            like_pred.extend(pred_like.cpu().numpy().tolist())
            click_y_all.extend(click_y.numpy().tolist())
            like_y_all.extend(like_y.numpy().tolist())

    click_auc = _safe_auc(roc_auc_score, click_y_all, click_pred)
    like_auc = _safe_auc(roc_auc_score, like_y_all, like_pred)
    return {
        "valLoss": total_loss / max(batches, 1),
        "clickAuc": click_auc,
        "likeAuc": like_auc,
        "auc": 0.5 * click_auc + 0.5 * like_auc,
    }


def _safe_auc(roc_auc_score, labels: list[float], scores: list[float]) -> float:
    if len(set(labels)) < 2:
        return 0.5
    return float(roc_auc_score(labels, scores))


def _bool_to_int(value: Any) -> int:
    return 1 if str(value).strip().lower() in {"1", "true", "t", "yes", "y"} else 0


def _safe_task_id(task_id: str) -> str:
    safe = "".join(ch if ch.isalnum() or ch in {"-", "_"} else "-" for ch in str(task_id))
    return safe[:80] or "task"


def _safe_number(value: Any) -> int | float | str:
    try:
        parsed = float(value)
        if parsed.is_integer():
            return int(parsed)
        return parsed
    except (TypeError, ValueError):
        return str(value)
