import os
import torch
import torch.nn as nn
import torch.nn.functional as F
import torch.optim as optim
from torch.utils.data import DataLoader
import numpy as np
from sklearn.metrics import roc_auc_score

from src.model.neumf import TASK_NAMES


class FocalLoss(nn.Module):
    """Focal Loss for imbalanced classification.

    alpha: weight for positive class (0.25 for typical CTR).
    gamma: focusing parameter, higher = more focus on hard samples.
    """

    def __init__(self, alpha=0.25, gamma=2.0):
        super().__init__()
        self.alpha = alpha
        self.gamma = gamma

    def forward(self, preds, targets):
        bce = F.binary_cross_entropy(preds, targets, reduction="none")
        pt = torch.where(targets == 1, preds, 1 - preds)
        focal_weight = (1 - pt) ** self.gamma
        alpha_weight = torch.where(targets == 1, self.alpha, 1 - self.alpha)
        return (alpha_weight * focal_weight * bce).mean()


class LabelSmoothingBCELoss(nn.Module):
    """BCE with label smoothing: hard 0/1 -> soft eps/(1-eps)."""

    def __init__(self, eps=0.05):
        super().__init__()
        self.eps = eps

    def forward(self, preds, targets):
        targets = targets * (1 - self.eps) + 0.5 * self.eps
        return F.binary_cross_entropy(preds, targets)


class Trainer:
    """Multi-task trainer for KuaiShou-NeuMF."""

    def __init__(self, model, lr=1e-3, weight_decay=1e-4, device="cpu",
                 checkpoint_dir=None, task_weights=None,
                 loss_type="focal", focal_alpha=0.25, focal_gamma=2.0,
                 label_smoothing=0.0, grad_clip_norm=1.0):
        self.model = model
        self.device = torch.device(
            device if torch.cuda.is_available() and device == "cuda" else "cpu")
        self.model.to(self.device)

        if loss_type == "focal":
            self.criterion = FocalLoss(alpha=focal_alpha, gamma=focal_gamma)
        elif loss_type == "label_smooth":
            self.criterion = LabelSmoothingBCELoss(eps=label_smoothing)
        else:
            self.criterion = nn.BCELoss()

        self.optimizer = optim.AdamW(
            model.parameters(), lr=lr, weight_decay=weight_decay)
        self.checkpoint_dir = checkpoint_dir
        if checkpoint_dir:
            os.makedirs(checkpoint_dir, exist_ok=True)
        self.task_names = model.task_names
        self.grad_clip_norm = grad_clip_norm

        if task_weights is None:
            task_weights = {t: 1.0 for t in self.task_names}
        self.task_weights = task_weights

    def train_step(self, batch):
        self.model.train()
        user_ids = batch["user_id"].to(self.device)
        video_ids = batch["video_id"].to(self.device)
        user_feats = batch["user_features"].to(self.device)
        video_feats = batch["video_features"].to(self.device)
        labels = batch["labels"]

        # Build model kwargs
        model_kwargs = {}
        if "history_video_ids" in batch:
            model_kwargs["history_video_ids"] = batch["history_video_ids"].to(self.device)
            model_kwargs["history_mask"] = batch["history_mask"].to(self.device)

        self.optimizer.zero_grad()
        outputs = self.model(user_ids, video_ids, user_feats, video_feats, **model_kwargs)

        total_loss = 0.0
        losses = {}
        for name in self.task_names:
            preds = outputs[name]
            target = labels[name].to(self.device).unsqueeze(1)
            loss = self.criterion(preds, target)
            w = self.task_weights.get(name, 1.0)
            total_loss += w * loss
            losses[name] = loss.item()

        total_loss.backward()
        if self.grad_clip_norm > 0:
            nn.utils.clip_grad_norm_(self.model.parameters(), self.grad_clip_norm)
        self.optimizer.step()
        return {"total": total_loss.item(), **losses}

    def evaluate(self, dataloader):
        self.model.eval()
        # Pre-allocate numpy arrays to avoid Python list memory overhead
        n_samples = len(dataloader.dataset)
        all_preds = {t: np.empty(n_samples, dtype=np.float32) for t in self.task_names}
        all_labels = {t: np.empty(n_samples, dtype=np.float32) for t in self.task_names}
        total_loss = 0.0
        num_batches = 0
        offset = 0

        with torch.no_grad():
            for batch in dataloader:
                user_ids = batch["user_id"].to(self.device)
                video_ids = batch["video_id"].to(self.device)
                user_feats = batch["user_features"].to(self.device)
                video_feats = batch["video_features"].to(self.device)
                labels = batch["labels"]

                model_kwargs = {}
                if "history_video_ids" in batch:
                    model_kwargs["history_video_ids"] = batch["history_video_ids"].to(self.device)
                    model_kwargs["history_mask"] = batch["history_mask"].to(self.device)

                outputs = self.model(user_ids, video_ids, user_feats, video_feats, **model_kwargs)

                batch_size = user_ids.size(0)
                batch_loss = 0.0
                for name in self.task_names:
                    preds = outputs[name]
                    target = labels[name].to(self.device).unsqueeze(1)
                    w = self.task_weights.get(name, 1.0)
                    batch_loss += w * self.criterion(preds, target)

                    all_preds[name][offset:offset+batch_size] = preds.cpu().numpy().flatten()
                    all_labels[name][offset:offset+batch_size] = target.cpu().numpy().flatten()

                total_loss += batch_loss.item()
                num_batches += 1
                offset += batch_size

        metrics = {"loss": total_loss / max(num_batches, 1)}
        for name in self.task_names:
            lbls = all_labels[name]
            prds = all_preds[name]
            if len(set(lbls)) > 1:
                metrics[f"auc_{name}"] = roc_auc_score(lbls, prds)
            else:
                metrics[f"auc_{name}"] = 0.5

        return metrics

    def save_checkpoint(self, name, epoch=None, val_auc=None, val_loss=None):
        if not self.checkpoint_dir:
            return
        path = os.path.join(self.checkpoint_dir, f"{name}.pt")
        torch.save({
            "epoch": epoch,
            "model_state_dict": self.model.state_dict(),
            "optimizer_state_dict": self.optimizer.state_dict(),
            "val_auc": val_auc,
            "val_loss": val_loss,
        }, path)

    def load_checkpoint(self, name):
        path = os.path.join(self.checkpoint_dir, f"{name}.pt")
        checkpoint = torch.load(path, map_location=self.device, weights_only=True)
        self.model.load_state_dict(checkpoint["model_state_dict"])
        self.optimizer.load_state_dict(checkpoint["optimizer_state_dict"])
        return checkpoint


def _build_model_and_data(config, train_df, test_df, feature_info,
                          train_seqs=None, train_seq_mask=None,
                          test_seqs=None, test_seq_mask=None):
    from src.data.dataset import CTRDataset, get_dataloader
    from src.model.neumf import KuaiShouNeuMF

    task_names = config["model"].get("task_names", TASK_NAMES)
    train_dataset = CTRDataset(train_df, feature_info, task_names=task_names,
                               seqs=train_seqs, seq_mask=train_seq_mask)
    test_dataset = CTRDataset(test_df, feature_info, task_names=task_names,
                              seqs=test_seqs, seq_mask=test_seq_mask)

    train_loader = get_dataloader(
        train_dataset, batch_size=config["training"]["batch_size"], shuffle=True)
    test_loader = get_dataloader(
        test_dataset, batch_size=config["training"]["batch_size"], shuffle=False)

    model = KuaiShouNeuMF(
        num_users=feature_info["num_users"],
        num_videos=feature_info["num_videos"],
        user_feat_dim=feature_info["user_feat_dim"],
        video_feat_dim=feature_info["video_feat_dim"],
        embed_dim=config["model"]["embed_dim"],
        user_feat_hidden=config["model"]["user_feat_hidden"],
        video_feat_hidden=config["model"]["video_feat_hidden"],
        mlp_dims=config["model"]["mlp_dims"],
        dropout=config["model"]["dropout"],
        task_names=task_names,
        use_bn=config["model"].get("use_bn", True),
        use_din=config["model"].get("use_din", False),
        max_seq_len=config["model"].get("max_seq_len", 20),
        din_hidden=config["model"].get("din_hidden", 32),
    )

    task_weights = config["model"].get("task_weights", None)

    trainer = Trainer(
        model=model,
        lr=config["training"]["lr"],
        weight_decay=config["training"]["weight_decay"],
        device=config["training"]["device"],
        checkpoint_dir=config["data"]["checkpoint_dir"],
        task_weights=task_weights,
        loss_type=config["training"].get("loss_type", "focal"),
        focal_alpha=config["training"].get("focal_alpha", 0.25),
        focal_gamma=config["training"].get("focal_gamma", 2.0),
        label_smoothing=config["training"].get("label_smoothing", 0.0),
        grad_clip_norm=config["training"].get("grad_clip_norm", 1.0),
    )

    return model, trainer, train_loader, test_loader


def _fmt(metrics):
    parts = []
    for k, v in metrics.items():
        if k == "loss":
            parts.append(f"Loss: {v:.4f}")
        elif k.startswith("auc_"):
            parts.append(f"{k[4:]}_AUC: {v:.4f}")
    return " - ".join(parts)


def _train_loop(trainer, train_loader, test_loader, config):
    epochs = config["training"]["epochs"]
    warmup_epochs = config["training"].get("warmup_epochs", 2)
    use_cosine = config["training"].get("cosine_scheduler", True)

    # Build schedulers
    if use_cosine:
        scheduler = optim.lr_scheduler.CosineAnnealingLR(
            trainer.optimizer, T_max=epochs - warmup_epochs, eta_min=1e-6)
    else:
        scheduler = optim.lr_scheduler.ReduceLROnPlateau(
            trainer.optimizer, mode="min", factor=0.5, patience=3, min_lr=1e-6)

    early_stop_patience = config["training"].get("early_stop_patience", 5)
    eval_every_n_batches = config["training"].get("eval_every_batches", 5000)
    base_lr = trainer.optimizer.param_groups[0]["lr"]

    best_auc = 0.0
    best_epoch = 0
    patience_counter = 0
    history = {"train_loss": [], "val_loss": [], "val_auc": [], "lr": [],
               **{f"val_auc_{t}": [] for t in trainer.task_names}}

    for epoch in range(epochs):
        # LR warmup
        if epoch < warmup_epochs:
            lr = base_lr * (epoch + 1) / warmup_epochs
            for pg in trainer.optimizer.param_groups:
                pg["lr"] = lr

        trainer.model.train()
        train_loss = 0.0
        num_batches = 0

        for batch in train_loader:
            loss_info = trainer.train_step(batch)
            train_loss += loss_info["total"]
            num_batches += 1

            if eval_every_n_batches > 0 and num_batches % eval_every_n_batches == 0:
                avg_loss = train_loss / num_batches
                m = trainer.evaluate(test_loader)
                print(f"Epoch {epoch+1} batch {num_batches} - "
                      f"Train: {avg_loss:.4f} - {_fmt(m)} - "
                      f"LR: {trainer.optimizer.param_groups[0]['lr']:.2e}")

        avg_train_loss = train_loss / max(num_batches, 1)
        metrics = trainer.evaluate(test_loader)
        history["train_loss"].append(avg_train_loss)
        history["val_loss"].append(metrics["loss"])
        history["val_auc"].append(metrics.get("auc_click", 0.0))
        for t in trainer.task_names:
            history[f"val_auc_{t}"].append(metrics.get(f"auc_{t}", 0.0))
        history["lr"].append(trainer.optimizer.param_groups[0]["lr"])

        print(f"Epoch {epoch+1}/{epochs} - "
              f"Train: {avg_train_loss:.4f} - {_fmt(metrics)} - "
              f"LR: {trainer.optimizer.param_groups[0]['lr']:.2e}")

        current_auc = metrics.get("auc_click", 0.0)
        if current_auc > best_auc:
            best_auc = current_auc
            best_epoch = epoch + 1
            patience_counter = 0
            trainer.save_checkpoint("best_model", epoch=epoch,
                                     val_auc=current_auc, val_loss=metrics["loss"])
        else:
            patience_counter += 1

        if patience_counter >= early_stop_patience:
            print(f"Early stopping at epoch {epoch+1}")
            break

        if epoch >= warmup_epochs:
            if use_cosine:
                scheduler.step()
            else:
                scheduler.step(metrics["loss"])

    return best_auc, best_epoch, history


def train_full(config_path="config.yaml"):
    """Normal in-memory training pipeline from config."""
    import yaml
    from src.data.preprocess import load_processed_data

    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    processed = load_processed_data(config["data"]["processed_dir"])
    model, trainer, train_loader, test_loader = _build_model_and_data(
        config, processed["train"], processed["test"], processed["feature_info"],
        train_seqs=processed.get("train_seqs"),
        train_seq_mask=processed.get("train_seq_mask"),
        test_seqs=processed.get("test_seqs"),
        test_seq_mask=processed.get("test_seq_mask"))

    best_auc, best_epoch, history = _train_loop(
        trainer, train_loader, test_loader, config)

    checkpoint_path = os.path.join(config["data"]["checkpoint_dir"], "best_model.pt")
    if os.path.exists(checkpoint_path):
        ckpt = trainer.load_checkpoint("best_model")
        print(f"Restored best from epoch {ckpt['epoch']+1} (click AUC: {best_auc:.4f})")

    print(f"Training complete. Best click AUC: {best_auc:.4f} at epoch {best_epoch}")
    return model, trainer, history


def train_streaming(config_path="config.yaml"):
    """Streaming training pipeline using ParquetCTRDataset."""
    import yaml
    import pickle
    from src.data.dataset import ParquetCTRDataset, get_dataloader
    from src.model.neumf import KuaiShouNeuMF

    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    processed_dir = config["data"]["processed_dir"]
    full_data_dir = os.path.join(processed_dir, "full_data")

    with open(os.path.join(processed_dir, "feature_info.pkl"), "rb") as f:
        feature_info = pickle.load(f)

    task_names = config["model"].get("task_names", TASK_NAMES)
    train_dataset = ParquetCTRDataset(
        os.path.join(full_data_dir, "train_chunks"), feature_info,
        shuffle=True, buffer_size=10000, task_names=task_names)
    test_dataset = ParquetCTRDataset(
        os.path.join(full_data_dir, "test_chunks"), feature_info,
        shuffle=False, task_names=task_names)

    train_loader = get_dataloader(
        train_dataset, batch_size=config["training"]["batch_size"], shuffle=False)
    test_loader = get_dataloader(
        test_dataset, batch_size=config["training"]["batch_size"], shuffle=False)

    print(f"Train chunks: {train_dataset.n_chunks}, "
          f"Test chunks: {test_dataset.n_chunks}")

    model = KuaiShouNeuMF(
        num_users=feature_info["num_users"],
        num_videos=feature_info["num_videos"],
        user_feat_dim=feature_info["user_feat_dim"],
        video_feat_dim=feature_info["video_feat_dim"],
        embed_dim=config["model"]["embed_dim"],
        user_feat_hidden=config["model"]["user_feat_hidden"],
        video_feat_hidden=config["model"]["video_feat_hidden"],
        mlp_dims=config["model"]["mlp_dims"],
        dropout=config["model"]["dropout"],
        task_names=task_names,
        use_bn=config["model"].get("use_bn", True),
    )

    task_weights = config["model"].get("task_weights", None)
    trainer = Trainer(
        model=model,
        lr=config["training"]["lr"],
        weight_decay=config["training"]["weight_decay"],
        device=config["training"]["device"],
        checkpoint_dir=config["data"]["checkpoint_dir"],
        task_weights=task_weights,
        loss_type=config["training"].get("loss_type", "focal"),
        focal_alpha=config["training"].get("focal_alpha", 0.25),
        focal_gamma=config["training"].get("focal_gamma", 2.0),
        label_smoothing=config["training"].get("label_smoothing", 0.0),
        grad_clip_norm=config["training"].get("grad_clip_norm", 1.0),
    )

    best_auc, best_epoch, history = _train_loop(
        trainer, train_loader, test_loader, config)

    checkpoint_path = os.path.join(config["data"]["checkpoint_dir"], "best_model.pt")
    if os.path.exists(checkpoint_path):
        ckpt = trainer.load_checkpoint("best_model")
        print(f"Restored best from epoch {ckpt['epoch']+1} (click AUC: {best_auc:.4f})")

    print(f"Training complete. Best click AUC: {best_auc:.4f} at epoch {best_epoch}")
    return model, trainer, history


# ---------------------------------------------------------------------------
# Incremental training
# ---------------------------------------------------------------------------

def _safe_label_encode(encoder, values):
    """Encode values with an existing LabelEncoder, assigning new IDs to unseen items.

    Returns:
        encoded: np.ndarray of int64 encoded IDs
        new_items: list of (original_value, new_id) for previously unseen values
    """
    known = set(encoder.classes_)
    encoded = np.empty(len(values), dtype=np.int64)
    unseen_map = {}
    new_items = []
    next_id = len(encoder.classes_)

    for i, val in enumerate(values):
        val_str = str(val)
        if val_str in known:
            encoded[i] = encoder.transform([val_str])[0]
        elif val_str in unseen_map:
            encoded[i] = unseen_map[val_str]
        else:
            encoded[i] = next_id
            unseen_map[val_str] = next_id
            new_items.append((val_str, next_id))
            next_id += 1

    return encoded, new_items


def _preprocess_incremental(train_df, test_df, user_feats, video_feats,
                             encoders, feature_info, max_seq_len=20):
    """Preprocess new data using existing encoders. Handles unseen users/videos.

    Mirrors the logic of preprocess_features() but reuses fitted encoders
    and assigns new IDs to previously unseen users and videos.

    Returns:
        train, test: processed DataFrames
        new_user_ids: list of (original_id, new_encoded_id)
        new_video_ids: list of (original_id, new_encoded_id)
        train_seqs, train_seq_mask, test_seqs, test_seq_mask
    """
    from src.data.preprocess import merge_features_to_logs, build_user_sequences

    train = merge_features_to_logs(train_df, user_feats, video_feats).copy()
    test = merge_features_to_logs(test_df, user_feats, video_feats).copy()

    # --- Target encoding from old maps, fallback to global_ctr ---
    global_ctr = encoders.get("global_ctr", 0.17)
    for df in [train, test]:
        df["video_ctr_te"] = df["video_id"].map(
            encoders.get("video_ctr_map", {})).fillna(global_ctr)
        df["video_imp_te"] = np.log1p(df["video_id"].map(
            encoders.get("video_imp_map", {})).fillna(0))
        df["user_ctr_te"] = df["user_id"].map(
            encoders.get("user_ctr_map", {})).fillna(global_ctr)
        df["user_imp_te"] = np.log1p(df["user_id"].map(
            encoders.get("user_imp_map", {})).fillna(0))

    # --- Temporal features ---
    first_date = pd.to_datetime(
        encoders.get("first_date_str", "20220422"), format="%Y%m%d")
    for df in [train, test]:
        df_date = pd.to_datetime(df["date"].astype(str), format="%Y%m%d")
        df["date_dow"] = df_date.dt.dayofweek.values
        df["date_is_weekend"] = (df["date_dow"] >= 5).astype(int).values
        df["date_days"] = (df_date - first_date).dt.days.values

    # --- ID Encoding with unseen-category handling ---
    user_ids_all = pd.concat([train["user_id"], test["user_id"]]).astype(str)
    video_ids_all = pd.concat([train["video_id"], test["video_id"]]).astype(str)

    user_encoded, new_users = _safe_label_encode(encoders["user_le"], user_ids_all)
    video_encoded, new_videos = _safe_label_encode(encoders["video_le"], video_ids_all)

    n_train = len(train)
    train["user_id_encoded"] = user_encoded[:n_train]
    test["user_id_encoded"] = user_encoded[n_train:]
    train["video_id_encoded"] = video_encoded[:n_train]
    test["video_id_encoded"] = video_encoded[n_train:]

    # --- Onehot features ---
    for col in feature_info.get("onehot_cols", []):
        if col in train.columns:
            train[col] = train[col].fillna(0).astype(int)
            test[col] = test[col].fillna(0).astype(int)

    # --- log1p stat columns ---
    for col in feature_info.get("stat_cols", []):
        if col in train.columns:
            train[col] = np.log1p(train[col].fillna(0).clip(lower=0))
            test[col] = np.log1p(test[col].fillna(0).clip(lower=0))

    # --- Apply existing scaler ---
    all_num_cols = encoders.get("all_num_cols", [])
    all_num_cols = [c for c in all_num_cols if c in train.columns]
    if all_num_cols:
        train_num = encoders["scaler"].transform(train[all_num_cols].fillna(0))
        test_num = encoders["scaler"].transform(test[all_num_cols].fillna(0))
        for i, col in enumerate(all_num_cols):
            train[f"{col}_norm"] = train_num[:, i]
            test[f"{col}_norm"] = test_num[:, i]

    # --- Tag and music_type encoding ---
    for col in ["tag", "music_type"]:
        if col in train.columns and f"{col}_le" in encoders:
            train_vals = train[col].fillna(-1).astype(str)
            test_vals = test[col].fillna(-1).astype(str)
            all_vals = pd.concat([train_vals, test_vals])
            encoded_all, _ = _safe_label_encode(encoders[f"{col}_le"], all_vals)
            train[f"{col}_encoded"] = encoded_all[:len(train)]
            test[f"{col}_encoded"] = encoded_all[len(train):]

    # --- Cross features ---
    cross_pairs = [
        ("user_ctr_te_norm", "video_ctr_te_norm"),
        ("user_imp_te_norm", "video_imp_te_norm"),
        ("user_ctr_te_norm", "video_imp_te_norm"),
        ("user_imp_te_norm", "video_ctr_te_norm"),
    ]
    for u_col, v_col in cross_pairs:
        if u_col in train.columns and v_col in train.columns:
            col_name = f"cross_{u_col}_{v_col}"
            train[col_name] = train[u_col] * train[v_col]
            test[col_name] = test[u_col] * test[v_col]

    # --- Build user behavior sequences ---
    train_seqs, train_seq_mask = build_user_sequences(train, max_seq_len=max_seq_len)
    test_seqs, test_seq_mask = build_user_sequences(test, max_seq_len=max_seq_len)

    # Keep only required columns
    keep = ["user_id_encoded", "video_id_encoded", "is_click"]
    keep += [c for c in feature_info["user_feat_cols"] if c in train.columns]
    keep += [c for c in feature_info["video_feat_cols"] if c in train.columns]
    cross_cols = feature_info.get("cross_cols", [])
    keep += [c for c in cross_cols if c in train.columns and c not in keep]

    train = train[keep].dropna(subset=["is_click"])
    test = test[keep].dropna(subset=["is_click"])

    return train, test, new_users, new_videos, train_seqs, train_seq_mask, test_seqs, test_seq_mask


def train_incremental(config_path="config.yaml", new_data_path=None):
    """Fine-tune a pre-trained model on new data without full retraining.

    Loads the existing checkpoint and encoders, processes new data while
    handling unseen users/videos via embedding expansion, then fine-tunes
    with a lower learning rate for fewer epochs.

    Config-driven: uses the [incremental] section of config.yaml.
    """
    import yaml
    import pickle
    import pandas as pd
    from src.data.preprocess import (
        load_and_merge_logs, load_and_merge_video_features, temporal_split,
    )
    from src.data.dataset import CTRDataset, get_dataloader
    from src.model.neumf import KuaiShouNeuMF

    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    processed_dir = config["data"]["processed_dir"]
    checkpoint_dir = config["data"]["checkpoint_dir"]
    inc_config = config.get("incremental", {})

    # ------------------------------------------------------------------
    # 1. Load existing encoders and feature_info
    # ------------------------------------------------------------------
    print("=" * 50)
    print("Incremental Training: loading existing artifacts...")
    print("=" * 50)

    with open(os.path.join(processed_dir, "encoders.pkl"), "rb") as f:
        encoders = pickle.load(f)
    with open(os.path.join(processed_dir, "feature_info.pkl"), "rb") as f:
        feature_info = pickle.load(f)

    # ------------------------------------------------------------------
    # 2. Load user features (small, always in memory)
    # ------------------------------------------------------------------
    raw_dir = new_data_path or config["data"]["raw_data_dir"]
    print(f"Loading user features from {raw_dir}...")
    user_feats = pd.read_csv(os.path.join(raw_dir, "user_features_27k.csv"))

    # ------------------------------------------------------------------
    # 3. Load and preprocess new data
    # ------------------------------------------------------------------
    max_log_rows = config["preprocessing"].get("max_log_rows", 200000)
    print(f"Loading new log data (max {max_log_rows} rows)...")
    logs = load_and_merge_logs(raw_dir, max_total_rows=max_log_rows)
    print(f"New data: {len(logs)} log rows")

    use_stat = config["preprocessing"].get("use_stat_features", True)
    video_ids = logs["video_id"].unique() if use_stat else None
    video_feats = load_and_merge_video_features(
        raw_dir, video_ids=video_ids,
        stat_chunksize=config["preprocessing"].get("stat_chunksize", 100000))

    train_df, test_df = temporal_split(
        logs, train_ratio=config["preprocessing"]["train_ratio"])
    print(f"New train: {len(train_df)}, New test: {len(test_df)}")

    max_seq_len = config["model"].get("max_seq_len", 20)
    result = _preprocess_incremental(
        train_df, test_df, user_feats=user_feats, video_feats=video_feats,
        encoders=encoders, feature_info=feature_info, max_seq_len=max_seq_len)
    train_processed, test_processed, new_users, new_videos = result[:4]
    train_seqs, train_seq_mask, test_seqs, test_seq_mask = result[4:]

    print(f"New users: {len(new_users)}, New videos: {len(new_videos)}")
    print(f"Train processed: {len(train_processed)}, "
          f"Test processed: {len(test_processed)}")

    # ------------------------------------------------------------------
    # 4. Build model from feature_info and load checkpoint
    # ------------------------------------------------------------------
    print("Building model and loading checkpoint...")
    task_names = config["model"].get("task_names", TASK_NAMES)

    model = KuaiShouNeuMF(
        num_users=feature_info["num_users"],
        num_videos=feature_info["num_videos"],
        user_feat_dim=feature_info["user_feat_dim"],
        video_feat_dim=feature_info["video_feat_dim"],
        embed_dim=config["model"]["embed_dim"],
        user_feat_hidden=config["model"]["user_feat_hidden"],
        video_feat_hidden=config["model"]["video_feat_hidden"],
        mlp_dims=config["model"]["mlp_dims"],
        dropout=config["model"]["dropout"],
        task_names=task_names,
        use_bn=config["model"].get("use_bn", True),
        use_din=config["model"].get("use_din", False),
        max_seq_len=config["model"].get("max_seq_len", 20),
        din_hidden=config["model"].get("din_hidden", 32),
    )

    ckpt_path = os.path.join(checkpoint_dir, "best_model.pt")
    if not os.path.exists(ckpt_path):
        raise FileNotFoundError(
            f"Checkpoint not found at {ckpt_path}. "
            "Run full training first to produce a checkpoint.")
    checkpoint = torch.load(ckpt_path, map_location="cpu", weights_only=True)
    model.load_state_dict(checkpoint["model_state_dict"])
    print(f"Loaded checkpoint: epoch {checkpoint.get('epoch', '?')}, "
          f"val_auc={checkpoint.get('val_auc', 0):.4f}")

    # ------------------------------------------------------------------
    # 5. Expand embeddings for new users/videos
    # ------------------------------------------------------------------
    new_num_users = feature_info["num_users"] + len(new_users)
    new_num_videos = feature_info["num_videos"] + len(new_videos)
    if new_users:
        model.expand_user_embedding(new_num_users, init_method="xavier")
        print(f"Expanded user embeddings: {feature_info['num_users']} "
              f"-> {new_num_users}")
    if new_videos:
        model.expand_video_embedding(new_num_videos, init_method="xavier")
        print(f"Expanded video embeddings: {feature_info['num_videos']} "
              f"-> {new_num_videos}")

    # Update feature_info for dataset construction
    feature_info["num_users"] = new_num_users
    feature_info["num_videos"] = new_num_videos
    model.num_users = new_num_users
    model.num_videos = new_num_videos

    # ------------------------------------------------------------------
    # 6. Create datasets and dataloaders
    # ------------------------------------------------------------------
    train_dataset = CTRDataset(train_processed, feature_info, task_names=task_names,
                               seqs=train_seqs, seq_mask=train_seq_mask)
    test_dataset = CTRDataset(test_processed, feature_info, task_names=task_names,
                              seqs=test_seqs, seq_mask=test_seq_mask)

    batch_size = inc_config.get("batch_size", config["training"]["batch_size"])
    train_loader = get_dataloader(train_dataset, batch_size=batch_size, shuffle=True)
    test_loader = get_dataloader(test_dataset, batch_size=batch_size, shuffle=False)

    # ------------------------------------------------------------------
    # 7. Create trainer with lower LR for fine-tuning
    # ------------------------------------------------------------------
    inc_lr = inc_config.get("lr", 1e-4)
    task_weights = config["model"].get("task_weights", None)

    trainer = Trainer(
        model=model,
        lr=inc_lr,
        weight_decay=config["training"]["weight_decay"],
        device=config["training"]["device"],
        checkpoint_dir=checkpoint_dir,
        task_weights=task_weights,
        loss_type=config["training"].get("loss_type", "focal"),
        focal_alpha=config["training"].get("focal_alpha", 0.25),
        focal_gamma=config["training"].get("focal_gamma", 2.0),
        label_smoothing=config["training"].get("label_smoothing", 0.0),
        grad_clip_norm=config["training"].get("grad_clip_norm", 1.0),
    )

    print(f"Fine-tuning LR: {inc_lr}, batch size: {batch_size}")

    # ------------------------------------------------------------------
    # 8. Fine-tune
    # ------------------------------------------------------------------
    inc_epochs = inc_config.get("epochs", 2)
    ft_config = dict(config["training"])
    ft_config["epochs"] = inc_epochs
    ft_config["warmup_epochs"] = 0  # no warmup for fine-tuning
    ft_config["early_stop_patience"] = inc_config.get("early_stop_patience", 3)
    ft_config["cosine_scheduler"] = inc_config.get("cosine_scheduler", False)

    print(f"Fine-tuning for {inc_epochs} epochs...")
    best_auc, best_epoch, history = _train_loop(
        trainer, train_loader, test_loader, ft_config)

    # Restore best checkpoint from this fine-tuning run
    best_path = os.path.join(checkpoint_dir, "best_model.pt")
    if os.path.exists(best_path):
        ckpt = trainer.load_checkpoint("best_model")
        print(f"Restored best from epoch {ckpt['epoch']+1} (click AUC: {best_auc:.4f})")

    # ------------------------------------------------------------------
    # 9. Save updated encoders (with new users/videos registered)
    # ------------------------------------------------------------------
    if new_users:
        for orig_id, new_id in new_users:
            encoders["user_le"].classes_ = np.append(
                encoders["user_le"].classes_, orig_id)
    if new_videos:
        for orig_id, new_id in new_videos:
            encoders["video_le"].classes_ = np.append(
                encoders["video_le"].classes_, orig_id)

    with open(os.path.join(processed_dir, "encoders.pkl"), "wb") as f:
        pickle.dump(encoders, f)

    updated_info = dict(feature_info)
    updated_info["num_users"] = new_num_users
    updated_info["num_videos"] = new_num_videos
    with open(os.path.join(processed_dir, "feature_info.pkl"), "wb") as f:
        pickle.dump(updated_info, f)
    print("Updated encoders and feature_info saved.")

    print(f"Incremental training complete. "
          f"Best click AUC: {best_auc:.4f} at epoch {best_epoch}")
    return model, trainer, history
