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
) -> dict[str, Any]:
    """Fine-tune the saved MMoE model on selected rows and return real metrics."""
    if len(rows) < 4:
        raise ValueError("MMoE fine-tune requires at least 4 rows")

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

    torch.set_num_threads(1)
    config = Config()
    config.DEVICE = "cpu"
    config.BATCH_SIZE = max(2, min(batch_size, len(rows)))
    setattr(sys.modules.get("__main__"), "SafeLabelEncoder", SafeLabelEncoder)

    prep = DataPreprocessor(config, SilentLogger())
    artifacts = ModelArtifactManager(model_dir=str(MMOE_CURRENT_DIR))
    prep.encoders = artifacts.load_encoders()
    prep.scaler = artifacts.load_scaler()
    prep.global_stats_df = artifacts.load_global_stats_df()
    cardinalities = artifacts.load_cardinalities()

    model = MMoEModel(
        num_numerical=len(config.NUMERICAL_FEATURES),
        num_categorical=len(config.CATEGORICAL_FEATURES),
        cardinalities=cardinalities,
    )
    model_path = MMOE_CURRENT_DIR / "complete_mmoe_model.pth"
    model.load_state_dict(torch.load(str(model_path), map_location="cpu"))
    model.to(config.DEVICE)

    df = _prepare_dataframe(rows, config, prep)
    split_at = max(2, min(len(df) - 1, int(len(df) * 0.8)))
    train_df = df.iloc[:split_at].copy()
    val_df = df.iloc[split_at:].copy()
    if val_df.empty:
        val_df = train_df.tail(1).copy()

    train_loader = _make_loader(torch, DataLoader, TensorDataset, train_df, config, shuffle=True)
    val_loader = _make_loader(torch, DataLoader, TensorDataset, val_df, config, shuffle=False)

    optimizer = torch.optim.Adam(model.parameters(), lr=learning_rate, weight_decay=config.WEIGHT_DECAY)
    best_state = copy.deepcopy(model.state_dict())
    best_auc = -math.inf
    history = []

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
            numerical = numerical.to(config.DEVICE)
            categorical = categorical.to(config.DEVICE)
            click_y = click_y.to(config.DEVICE)
            like_y = like_y.to(config.DEVICE)

            optimizer.zero_grad()
            pred_click, pred_like = model(numerical, categorical)
            click_loss = F.binary_cross_entropy(pred_click, click_y)
            like_loss = focal_loss(pred_like, like_y, alpha=0.975)
            loss = config.CLICK_LOSS_WEIGHT * click_loss + config.LIKE_LOSS_WEIGHT * like_loss
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=5.0)
            optimizer.step()

            total_loss += float(loss.item())
            batches += 1
            progress.set_postfix(loss=f"{total_loss / max(batches, 1):.4f}")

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
        if metrics["auc"] > best_auc:
            best_auc = metrics["auc"]
            best_state = copy.deepcopy(model.state_dict())

    model.load_state_dict(best_state)
    checkpoint_dir = ROOT / "runtime" / "mmoe"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = checkpoint_dir / f"{_safe_task_id(task_id)}-{int(time.time())}.pth"
    torch.save(model.state_dict(), checkpoint_path)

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
