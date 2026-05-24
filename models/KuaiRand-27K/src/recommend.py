import torch
import torch.nn as nn
from typing import List, Dict, Optional

class RecommendationEngine:
    """Generate Top-N recommendations using trained NeuMF model."""

    def __init__(self, model: nn.Module, device="cpu"):
        self.model = model
        self.device = torch.device(device if torch.cuda.is_available() and device == "cuda" else "cpu")
        self.model.to(self.device)
        self.model.eval()

    def predict_ctr_batch(
        self,
        user_id: int,
        user_features: torch.Tensor,
        candidate_video_ids: List[int],
        candidate_video_features: List[torch.Tensor],
    ):
        """Predict CTR for a batch of candidate videos for one user."""
        self.model.eval()
        with torch.no_grad():
            user_ids = torch.full((len(candidate_video_ids),), user_id, dtype=torch.long)
            video_ids = torch.tensor(candidate_video_ids, dtype=torch.long)
            user_feats = user_features.unsqueeze(0).expand(len(candidate_video_ids), -1)
            video_feats = torch.stack(candidate_video_features)

            user_ids = user_ids.to(self.device)
            video_ids = video_ids.to(self.device)
            user_feats = user_feats.to(self.device)
            video_feats = video_feats.to(self.device)

            scores = self.model(user_ids, video_ids, user_feats, video_feats)
            return scores.cpu().squeeze(-1).tolist()

    def recommend_for_user(
        self,
        user_id: int,
        user_features: torch.Tensor,
        candidate_video_ids: List[int],
        candidate_video_features: List[torch.Tensor],
        top_n: int = 10,
        exclude_video_ids: Optional[List[int]] = None,
    ) -> List[Dict]:
        """Generate Top-N recommendations for a user."""
        if exclude_video_ids:
            filtered = [
                (vid, vfeat) for vid, vfeat in zip(candidate_video_ids, candidate_video_features)
                if vid not in exclude_video_ids
            ]
            if not filtered:
                return []
            candidate_video_ids, candidate_video_features = zip(*filtered)
            candidate_video_ids = list(candidate_video_ids)
            candidate_video_features = list(candidate_video_features)

        scores = self.predict_ctr_batch(
            user_id, user_features, candidate_video_ids, candidate_video_features
        )

        # Pair video_id with score and sort
        video_scores = list(zip(candidate_video_ids, scores))
        video_scores.sort(key=lambda x: x[1], reverse=True)

        recommendations = []
        for vid, score in video_scores[:top_n]:
            recommendations.append({
                "video_id": int(vid),
                "score": float(score),
            })
        return recommendations

    def recommend_for_users(
        self,
        user_ids: List[int],
        user_features_list: List[torch.Tensor],
        all_video_ids: List[int],
        all_video_features: List[torch.Tensor],
        top_n: int = 10,
        exclude_seen_dict: Optional[Dict[int, List[int]]] = None,
    ) -> Dict[int, List[Dict]]:
        """Generate Top-N recommendations for multiple users."""
        results = {}
        for i, uid in enumerate(user_ids):
            exclude = exclude_seen_dict.get(uid) if exclude_seen_dict else None
            recs = self.recommend_for_user(
                user_id=uid,
                user_features=user_features_list[i],
                candidate_video_ids=all_video_ids,
                candidate_video_features=all_video_features,
                top_n=top_n,
                exclude_video_ids=exclude,
            )
            results[uid] = recs
        return results