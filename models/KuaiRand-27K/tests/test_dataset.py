import torch
import pandas as pd
import pytest
from src.data.dataset import CTRDataset, get_dataloader

def test_dataset_length():
    # Create dummy data
    df = pd.DataFrame({
        "user_id_encoded": [0, 1, 2, 0, 1],
        "video_id_encoded": [0, 1, 2, 3, 4],
        "is_click": [1, 0, 1, 0, 1],
        "onehot_feat0": [1, 1, 0, 1, 0],
        "onehot_feat1": [0, 1, 1, 0, 1],
        "follow_user_num_norm": [0.1, 0.2, 0.3, 0.1, 0.2],
        "video_duration_norm": [0.5, 0.6, 0.7, 0.5, 0.6],
        "play_cnt_norm": [0.2, 0.3, 0.4, 0.2, 0.3],
        "tag_encoded": [0, 1, 2, 0, 1],
        "music_type_encoded": [0, 1, 0, 1, 0],
    })
    feature_info = {
        "user_feat_cols": ["onehot_feat0", "onehot_feat1", "follow_user_num_norm"],
        "video_feat_cols": ["video_duration_norm", "play_cnt_norm", "tag_encoded", "music_type_encoded"],
    }
    dataset = CTRDataset(df, feature_info)
    assert len(dataset) == 5

def test_dataset_getitem():
    df = pd.DataFrame({
        "user_id_encoded": [0, 1, 2],
        "video_id_encoded": [0, 1, 2],
        "is_click": [1, 0, 1],
        "onehot_feat0": [1, 0, 1],
        "video_duration_norm": [0.5, 0.6, 0.7],
        "tag_encoded": [0, 1, 2],
    })
    feature_info = {
        "user_feat_cols": ["onehot_feat0"],
        "video_feat_cols": ["video_duration_norm", "tag_encoded"],
    }
    dataset = CTRDataset(df, feature_info)
    sample = dataset[0]
    assert "user_id" in sample
    assert "video_id" in sample
    assert "user_features" in sample
    assert "video_features" in sample
    assert "label" in sample
    assert sample["user_id"].dtype == torch.long
    assert sample["video_id"].dtype == torch.long
    assert sample["user_features"].dtype == torch.float
    assert sample["video_features"].dtype == torch.float
    assert sample["label"].dtype == torch.float
    assert sample["user_features"].shape == torch.Size([1])
    assert sample["video_features"].shape == torch.Size([2])

def test_dataset_dataloader():
    df = pd.DataFrame({
        "user_id_encoded": list(range(100)),
        "video_id_encoded": list(range(100)),
        "is_click": [1] * 50 + [0] * 50,
        "onehot_feat0": [1] * 100,
        "video_duration_norm": [0.5] * 100,
        "tag_encoded": [0] * 100,
    })
    feature_info = {
        "user_feat_cols": ["onehot_feat0"],
        "video_feat_cols": ["video_duration_norm", "tag_encoded"],
    }
    dataset = CTRDataset(df, feature_info)
    loader = get_dataloader(dataset, batch_size=16, shuffle=True)
    batch = next(iter(loader))
    assert batch["user_id"].shape == (16,)
    assert batch["video_id"].shape == (16,)
    assert batch["label"].shape == (16,)
    assert batch["user_features"].shape == (16, 1)
    assert batch["video_features"].shape == (16, 2)
