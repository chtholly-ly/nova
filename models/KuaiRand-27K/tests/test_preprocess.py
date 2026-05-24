import os
import pickle
import pytest
import pandas as pd
from src.data.preprocess import (
    load_and_merge_logs,
    load_and_merge_video_features,
    merge_features_to_logs,
    temporal_split,
    preprocess_features,
    save_processed_data,
    load_processed_data,
)

@pytest.fixture
def raw_data_dir():
    return "KuaiRand-27K/data"

@pytest.fixture
def processed_dir(tmp_path):
    return str(tmp_path / "processed")

def test_load_and_merge_logs(raw_data_dir):
    df = load_and_merge_logs(raw_data_dir)
    assert df is not None
    assert "user_id" in df.columns
    assert "video_id" in df.columns
    assert "is_click" in df.columns
    assert len(df) > 0

def test_load_and_merge_video_features(raw_data_dir):
    result = load_and_merge_video_features(raw_data_dir)
    assert isinstance(result, tuple) and len(result) == 2
    basic, stat = result
    assert basic is not None
    assert "video_id" in basic.columns
    assert len(basic) > 0
    # stat is None when no video_ids provided
    assert stat is None

def test_temporal_split(raw_data_dir):
    df = load_and_merge_logs(raw_data_dir)
    train_df, test_df = temporal_split(df, train_ratio=0.7)
    assert len(train_df) > 0
    assert len(test_df) > 0
    # Test set should be later in time
    assert train_df["date"].max() <= test_df["date"].min()

def test_preprocess_features_shape(raw_data_dir):
    logs = load_and_merge_logs(raw_data_dir)
    video_feats = load_and_merge_video_features(raw_data_dir)
    user_feats = pd.read_csv(os.path.join(raw_data_dir, "user_features_27k.csv"))
    train_df, test_df = temporal_split(logs, train_ratio=0.7)
    train_processed, test_processed, encoders, feature_info = preprocess_features(
        train_df, test_df, user_feats, video_feats
    )
    assert "user_id_encoded" in train_processed.columns
    assert "video_id_encoded" in train_processed.columns
    assert "is_click" in train_processed.columns
    assert len(train_processed) > 0
    assert len(test_processed) > 0

def test_save_and_load_processed(processed_dir, raw_data_dir):
    logs = load_and_merge_logs(raw_data_dir)
    video_feats = load_and_merge_video_features(raw_data_dir)
    user_feats = pd.read_csv(os.path.join(raw_data_dir, "user_features_27k.csv"))
    train_df, test_df = temporal_split(logs, train_ratio=0.7)
    train_processed, test_processed, encoders, feature_info = preprocess_features(
        train_df, test_df, user_feats, video_feats
    )
    save_processed_data(processed_dir, train_processed, test_processed, encoders, feature_info)
    loaded = load_processed_data(processed_dir)
    assert "train" in loaded
    assert "test" in loaded
    assert "encoders" in loaded
    assert "feature_info" in loaded