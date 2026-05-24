import torch
import pytest
from src.recommend import RecommendationEngine
from src.model.neumf import KuaiShouNeuMF

def test_recommend_top_n():
    model = KuaiShouNeuMF(
        num_users=10, num_videos=20,
        user_feat_dim=5, video_feat_dim=5, embed_dim=16
    )
    engine = RecommendationEngine(model, device="cpu")

    # Mock feature lookup
    def mock_user_feat(uid):
        return torch.randn(5)
    def mock_video_feat(vid):
        return torch.randn(5)

    recommendations = engine.recommend_for_user(
        user_id=0,
        user_features=mock_user_feat(0),
        candidate_video_ids=list(range(1, 20)),
        candidate_video_features=[mock_video_feat(v) for v in range(1, 20)],
        top_n=5,
    )
    assert len(recommendations) == 5
    # Should be sorted by score descending
    scores = [r["score"] for r in recommendations]
    assert scores == sorted(scores, reverse=True)

def test_recommend_excludes_seen():
    model = KuaiShouNeuMF(
        num_users=2, num_videos=10,
        user_feat_dim=3, video_feat_dim=3, embed_dim=8
    )
    engine = RecommendationEngine(model, device="cpu")

    seen = [1, 2, 3]
    recommendations = engine.recommend_for_user(
        user_id=0,
        user_features=torch.randn(3),
        candidate_video_ids=list(range(10)),
        candidate_video_features=[torch.randn(3) for _ in range(10)],
        top_n=5,
        exclude_video_ids=seen,
    )
    rec_ids = [r["video_id"] for r in recommendations]
    assert not any(vid in rec_ids for vid in seen)