import os
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import DataLoader
import numpy as np
from sklearn.metrics import roc_auc_score

class IncrementalTrainer:
    """Incremental training for online learning support."""

    def __init__(
        self,
        checkpoint_dir,
        lr=1e-4,
        weight_decay=1e-4,
        device="cpu",
        model=None,
    ):
        self.checkpoint_dir = checkpoint_dir
        self.device = torch.device(device if torch.cuda.is_available() and device == "cuda" else "cpu")
        self.lr = lr
        self.weight_decay = weight_decay

        # Load existing model or use provided model
        if model is not None:
            self.model = model
        else:
            self.model = None
            self._load_model()

        if self.model is not None:
            self.model.to(self.device)
            self.criterion = nn.BCELoss()
            self.optimizer = optim.AdamW(
                self.model.parameters(), lr=lr, weight_decay=weight_decay
            )

    def _load_model(self):
        """Load the latest model checkpoint."""
        best_path = os.path.join(self.checkpoint_dir, "best_model.pt")
        if os.path.exists(best_path):
            state_dict = torch.load(best_path, map_location="cpu")
            # We need to infer model architecture from state_dict
            num_users = state_dict["user_embedding.weight"].shape[0]
            num_videos = state_dict["video_embedding.weight"].shape[0]
            embed_dim = state_dict["user_embedding.weight"].shape[1]

            # Infer feature dims from mlp layers
            mlp_keys = [k for k in state_dict.keys() if "mlp" in k and "weight" in k]
            if mlp_keys:
                first_layer_shape = state_dict[mlp_keys[0]].shape
                user_feat_dim = 20  # Default
                video_feat_dim = 15  # Default
            else:
                user_feat_dim = 20
                video_feat_dim = 15

            from src.model.neumf import KuaiShouNeuMF
            self.model = KuaiShouNeuMF(
                num_users=num_users,
                num_videos=num_videos,
                user_feat_dim=user_feat_dim,
                video_feat_dim=video_feat_dim,
                embed_dim=embed_dim,
            )
            self.model.load_state_dict(state_dict)

    def expand_embeddings(self, new_num_users=None, new_num_videos=None):
        """Expand embedding tables for new users/videos."""
        if new_num_users is not None:
            self.model.expand_user_embedding(new_num_users, init_method="xavier")
        if new_num_videos is not None:
            self.model.expand_video_embedding(new_num_videos, init_method="xavier")

    def train_one_epoch(self, dataloader):
        """Train for one epoch on new data."""
        self.model.train()
        total_loss = 0.0
        num_batches = 0

        for batch in dataloader:
            self.optimizer.zero_grad()
            user_ids = batch["user_id"].to(self.device)
            video_ids = batch["video_id"].to(self.device)
            user_feats = batch["user_features"].to(self.device)
            video_feats = batch["video_features"].to(self.device)
            labels = batch["label"].to(self.device).unsqueeze(1)

            preds = self.model(user_ids, video_ids, user_feats, video_feats)
            loss = self.criterion(preds, labels)
            loss.backward()
            self.optimizer.step()

            total_loss += loss.item()
            num_batches += 1

        return total_loss / max(num_batches, 1)

    def incremental_train(
        self,
        train_df,
        feature_info,
        epochs=2,
        batch_size=1024,
    ):
        """Run incremental training on new data."""
        from src.data.dataset import CTRDataset, get_dataloader

        # Update model feature dims
        self.model.user_feat_dim = feature_info["user_feat_dim"]
        self.model.video_feat_dim = feature_info["video_feat_dim"]

        dataset = CTRDataset(train_df, feature_info)
        loader = get_dataloader(dataset, batch_size=batch_size, shuffle=True)

        losses = []
        for epoch in range(epochs):
            loss = self.train_one_epoch(loader)
            losses.append(loss)
            print(f"Incremental Epoch {epoch+1}/{epochs} - Loss: {loss:.4f}")

        return losses

    def save_checkpoint(self, name):
        """Save incremental checkpoint."""
        path = os.path.join(self.checkpoint_dir, f"{name}.pt")
        torch.save({
            "epoch": 0,
            "model_state_dict": self.model.state_dict(),
            "optimizer_state_dict": self.optimizer.state_dict(),
        }, path)
        print(f"Checkpoint saved: {path}")

    def evaluate(self, dataloader):
        """Evaluate on test data."""
        self.model.eval()
        all_preds = []
        all_labels = []
        total_loss = 0.0
        num_batches = 0

        with torch.no_grad():
            for batch in dataloader:
                user_ids = batch["user_id"].to(self.device)
                video_ids = batch["video_id"].to(self.device)
                user_feats = batch["user_features"].to(self.device)
                video_feats = batch["video_features"].to(self.device)
                labels = batch["label"].to(self.device).unsqueeze(1)

                preds = self.model(user_ids, video_ids, user_feats, video_feats)
                loss = self.criterion(preds, labels)
                total_loss += loss.item()
                num_batches += 1

                all_preds.extend(preds.cpu().numpy().flatten())
                all_labels.extend(labels.cpu().numpy().flatten())

        avg_loss = total_loss / max(num_batches, 1)
        auc = roc_auc_score(all_labels, all_preds) if len(set(all_labels)) > 1 else 0.5
        return {"loss": avg_loss, "auc": auc}