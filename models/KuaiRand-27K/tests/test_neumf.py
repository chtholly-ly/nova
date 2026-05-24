import torch
import pytest
from src.model.neumf import KuaiShouNeuMF

def test_model_forward_shape():
    num_users = 100
    num_videos = 500
    user_feat_dim = 20
    video_feat_dim = 15

    model = KuaiShouNeuMF(
        num_users=num_users,
        num_videos=num_videos,
        user_feat_dim=user_feat_dim,
        video_feat_dim=video_feat_dim,
        embed_dim=64,
        user_feat_hidden=32,
        video_feat_hidden=32,
        mlp_dims=[128, 64, 32],
        dropout=0.2,
    )

    batch_size = 16
    user_ids = torch.randint(0, num_users, (batch_size,))
    video_ids = torch.randint(0, num_videos, (batch_size,))
    user_feats = torch.randn(batch_size, user_feat_dim)
    video_feats = torch.randn(batch_size, video_feat_dim)

    output = model(user_ids, video_ids, user_feats, video_feats)
    assert output.shape == (batch_size, 1)
    # Output should be in (0, 1) after sigmoid
    assert (output >= 0).all() and (output <= 1).all()

def test_model_embedding_expansion():
    """Test that embedding table can be expanded for new users/videos."""
    model = KuaiShouNeuMF(
        num_users=100,
        num_videos=500,
        user_feat_dim=10,
        video_feat_dim=10,
        embed_dim=64,
    )
    old_user_weight = model.user_embedding.weight.data.clone()

    # Expand user embedding
    model.expand_user_embedding(new_num_users=150, init_method="xavier")
    assert model.user_embedding.num_embeddings == 150
    # Old weights should be preserved
    assert torch.equal(model.user_embedding.weight.data[:100], old_user_weight)

def test_model_save_load(tmp_path):
    model = KuaiShouNeuMF(
        num_users=100,
        num_videos=500,
        user_feat_dim=10,
        video_feat_dim=10,
        embed_dim=64,
    )
    save_path = str(tmp_path / "model.pt")
    model.save(save_path)

    new_model = KuaiShouNeuMF(
        num_users=100,
        num_videos=500,
        user_feat_dim=10,
        video_feat_dim=10,
        embed_dim=64,
    )
    new_model.load(save_path)
    # Check weights match
    assert torch.equal(model.user_embedding.weight, new_model.user_embedding.weight)