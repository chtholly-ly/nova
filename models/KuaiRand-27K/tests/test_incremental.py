import os
import torch
import pytest
from src.incremental_train import IncrementalTrainer
from src.model.neumf import KuaiShouNeuMF
from src.data.dataset import CTRDataset
import pandas as pd

def test_incremental_trainer_load(tmp_path):
    # Save a model first
    model = KuaiShouNeuMF(
        num_users=50, num_videos=100,
        user_feat_dim=5, video_feat_dim=5, embed_dim=16
    )
    ckpt_dir = str(tmp_path / "ckpt")
    os.makedirs(ckpt_dir, exist_ok=True)
    torch.save(model.state_dict(), os.path.join(ckpt_dir, "best_model.pt"))

    # Load in incremental trainer
    inc_trainer = IncrementalTrainer(
        checkpoint_dir=ckpt_dir,
        lr=1e-4,
        device="cpu",
    )
    assert inc_trainer.model is not None

def test_incremental_train_one_epoch(tmp_path):
    # Create and save initial model
    model = KuaiShouNeuMF(
        num_users=20, num_videos=30,
        user_feat_dim=3, video_feat_dim=3, embed_dim=8
    )
    ckpt_dir = str(tmp_path / "ckpt")
    os.makedirs(ckpt_dir, exist_ok=True)
    torch.save(model.state_dict(), os.path.join(ckpt_dir, "best_model.pt"))

    inc_trainer = IncrementalTrainer(checkpoint_dir=ckpt_dir, lr=1e-4, device="cpu")

    # Create new data
    df = pd.DataFrame({
        "user_id_encoded": list(range(10)),
        "video_id_encoded": list(range(10)),
        "is_click": [1, 0] * 5,
        "feat1": [0.1] * 10,
        "feat2": [0.2] * 10,
        "vfeat1": [0.3] * 10,
    })
    feature_info = {
        "user_feat_cols": ["feat1", "feat2"],
        "video_feat_cols": ["vfeat1"],
    }
    dataset = CTRDataset(df, feature_info)
    loader = torch.utils.data.DataLoader(dataset, batch_size=4, shuffle=True)

    # Train one epoch
    loss = inc_trainer.train_one_epoch(loader)
    assert loss > 0

    # Save updated model
    inc_trainer.save_checkpoint("incremental_1")
    assert os.path.exists(os.path.join(ckpt_dir, "incremental_1.pt"))

def test_embedding_expansion_on_new_ids(tmp_path):
    """Test that model can handle new users/videos via embedding expansion."""
    model = KuaiShouNeuMF(
        num_users=10, num_videos=10,
        user_feat_dim=2, video_feat_dim=2, embed_dim=8
    )
    ckpt_dir = str(tmp_path / "ckpt")
    os.makedirs(ckpt_dir, exist_ok=True)
    torch.save(model.state_dict(), os.path.join(ckpt_dir, "best_model.pt"))

    inc_trainer = IncrementalTrainer(checkpoint_dir=ckpt_dir, lr=1e-4, device="cpu")

    # Simulate new user and video
    inc_trainer.expand_embeddings(new_num_users=15, new_num_videos=20)
    assert inc_trainer.model.num_users == 15
    assert inc_trainer.model.num_videos == 20