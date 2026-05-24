import os
import torch
import pytest
from src.train import Trainer
from src.model.neumf import KuaiShouNeuMF

def test_trainer_initialization(tmp_path):
    model = KuaiShouNeuMF(
        num_users=100, num_videos=500,
        user_feat_dim=10, video_feat_dim=10, embed_dim=32
    )
    trainer = Trainer(
        model=model,
        lr=1e-3,
        weight_decay=1e-4,
        device="cpu",
        checkpoint_dir=str(tmp_path / "ckpt"),
    )
    assert trainer.model is not None
    assert trainer.device == "cpu"

def test_trainer_one_batch():
    """Test that the model can train on a single batch."""
    import pandas as pd
    from torch.utils.data import DataLoader
    from src.data.dataset import CTRDataset

    # Create tiny dataset
    df = pd.DataFrame({
        "user_id_encoded": list(range(32)),
        "video_id_encoded": list(range(32)),
        "is_click": [1, 0] * 16,
        "feat1": [0.1] * 32,
        "feat2": [0.2] * 32,
        "vfeat1": [0.3] * 32,
    })
    feature_info = {
        "user_feat_cols": ["feat1", "feat2"],
        "video_feat_cols": ["vfeat1"],
    }
    dataset = CTRDataset(df, feature_info)
    loader = DataLoader(dataset, batch_size=16, shuffle=True)

    model = KuaiShouNeuMF(
        num_users=32, num_videos=32,
        user_feat_dim=2, video_feat_dim=1, embed_dim=16
    )
    trainer = Trainer(model=model, lr=1e-3, device="cpu", checkpoint_dir=None)
    batch = next(iter(loader))
    loss = trainer.train_step(batch)
    assert loss > 0

def test_trainer_save_checkpoint(tmp_path):
    model = KuaiShouNeuMF(
        num_users=10, num_videos=10,
        user_feat_dim=2, video_feat_dim=2, embed_dim=8
    )
    ckpt_dir = str(tmp_path / "ckpt")
    trainer = Trainer(model=model, lr=1e-3, device="cpu", checkpoint_dir=ckpt_dir)
    trainer.save_checkpoint("test_epoch", epoch=1, val_auc=0.5)
    assert os.path.exists(os.path.join(ckpt_dir, "test_epoch.pt"))