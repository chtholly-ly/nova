import numpy as np
from sklearn.metrics import roc_auc_score, log_loss

def compute_auc(labels, preds):
    if len(set(labels)) < 2:
        return 0.5
    return roc_auc_score(labels, preds)

def compute_logloss(labels, preds, eps=1e-15):
    preds = np.clip(preds, eps, 1 - eps)
    return log_loss(labels, preds)

def compute_hit_rate(test_items, predictions, k=10):
    top_k = predictions[:k]
    hits = len(set(test_items) & set(top_k))
    return hits / len(test_items) if test_items else 0.0

def compute_ndcg(test_items, predictions, k=10):
    test_set = set(test_items)
    if not test_set:
        return 0.0
    dcg = 0.0
    for i, item in enumerate(predictions[:k]):
        if item in test_set:
            dcg += 1.0 / np.log2(i + 2)
    ideal_order = list(test_set)[:k]
    idcg = 0.0
    for i in range(len(ideal_order)):
        idcg += 1.0 / np.log2(i + 2)
    return dcg / idcg if idcg > 0 else 0.0

def evaluate_ctr(labels, preds):
    return {
        "auc": compute_auc(labels, preds),
        "logloss": compute_logloss(labels, preds),
    }

def evaluate_top_n(
    user_id,
    all_video_ids,
    positive_video_ids,
    pred_scores,
    k=10,
):
    candidates = list(all_video_ids)
    ranked = sorted(candidates, key=lambda v: pred_scores.get(v, 0.0), reverse=True)
    return {
        "user_id": user_id,
        "hit_rate": compute_hit_rate(positive_video_ids, ranked, k=k),
        "ndcg": compute_ndcg(positive_video_ids, ranked, k=k),
    }

def evaluate_recommendations(model, test_df, feature_info, device="cpu",
                             k_values=(5, 10, 20), num_neg_samples=100,
                             random_seed=42, score_task="click"):
    """Evaluate recommendation quality (HitRate, NDCG) for test users.

    For each user in test_df, builds a candidate set of their positive test videos
    plus sampled negatives, scores all candidates with the model, and computes
    ranking metrics.

    Args:
        score_task: which task head to use for ranking (default 'click').
                    Works with single-output models (returns tensor) and
                    multi-task models (returns dict of name -> tensor).

    Returns: dict of metric_name -> float
    """
    import torch
    import numpy as np
    import pandas as pd

    model.eval()
    rng = np.random.default_rng(random_seed)
    device_t = torch.device(device if torch.cuda.is_available() and device == "cuda" else "cpu")
    model.to(device_t)

    # Build video feature lookup from test data
    video_rows = test_df.drop_duplicates(subset=["video_id_encoded"])
    video_feat_map = {}
    for _, row in video_rows.iterrows():
        vid = int(row["video_id_encoded"])
        feats = torch.tensor(
            row[feature_info["video_feat_cols"]].values.astype(np.float32),
            dtype=torch.float,
        )
        video_feat_map[vid] = feats

    all_video_ids = list(video_feat_map.keys())
    print(f"  Video feature map: {len(all_video_ids)} unique videos")

    user_groups = test_df.groupby("user_id_encoded")

    hit_rates = {k: [] for k in k_values}
    ndcgs = {k: [] for k in k_values}
    n_users = 0

    with torch.no_grad():
        for user_id, group in user_groups:
            positive_videos = group["video_id_encoded"].tolist()
            positive_videos = [v for v in positive_videos if v in video_feat_map]
            if not positive_videos:
                continue

            n_users += 1
            user_feats = torch.tensor(
                group.iloc[0][feature_info["user_feat_cols"]].values.astype(np.float32),
                dtype=torch.float,
            )

            negative_pool = [v for v in all_video_ids if v not in set(positive_videos)]
            n_neg = min(num_neg_samples, len(negative_pool))
            if n_neg > 0:
                negatives = rng.choice(negative_pool, size=n_neg, replace=False).tolist()
            else:
                negatives = []

            candidate_ids = positive_videos + negatives
            candidate_feats = [video_feat_map[vid] for vid in candidate_ids]

            user_ids_t = torch.full((len(candidate_ids),), user_id, dtype=torch.long, device=device_t)
            video_ids_t = torch.tensor(candidate_ids, dtype=torch.long, device=device_t)
            user_feats_t = user_feats.unsqueeze(0).expand(len(candidate_ids), -1).to(device_t)
            video_feats_t = torch.stack(candidate_feats).to(device_t)

            outputs = model(user_ids_t, video_ids_t, user_feats_t, video_feats_t)

            # Handle both single-output and multi-task models
            if isinstance(outputs, dict):
                scores = outputs[score_task].cpu().squeeze(-1).tolist()
            else:
                scores = outputs.cpu().squeeze(-1).tolist()

            scored = list(zip(candidate_ids, scores))
            scored.sort(key=lambda x: x[1], reverse=True)
            ranked = [vid for vid, _ in scored]

            for k in k_values:
                hr = compute_hit_rate(positive_videos, ranked, k)
                ndcg_val = compute_ndcg(positive_videos, ranked, k)
                hit_rates[k].append(hr)
                ndcgs[k].append(ndcg_val)

    print(f"  Evaluated {n_users} users with {num_neg_samples} negatives each")

    results = {}
    for k in k_values:
        results[f"HitRate@{k}"] = float(np.mean(hit_rates[k]))
        results[f"NDCG@{k}"] = float(np.mean(ndcgs[k]))
    return results


def evaluate_multitask_ctr(model, test_df, feature_info, device="cpu",
                           batch_size=1024, task_names=None):
    """Compute AUC/LogLoss for all tasks by scoring test samples in batches.

    Returns: dict of metric_name -> float
    """
    import torch
    from src.data.dataset import CTRDataset, get_dataloader

    if task_names is None:
        task_names = getattr(model, "task_names", ["click", "long_view", "like"])

    model.eval()
    device_t = torch.device(device if torch.cuda.is_available() and device == "cuda" else "cpu")
    model.to(device_t)

    dataset = CTRDataset(test_df, feature_info, task_names=task_names)
    loader = get_dataloader(dataset, batch_size=batch_size, shuffle=False)

    all_preds = {t: [] for t in task_names}
    all_labels = {t: [] for t in task_names}

    with torch.no_grad():
        for batch in loader:
            outputs = model(
                batch["user_id"].to(device_t),
                batch["video_id"].to(device_t),
                batch["user_features"].to(device_t),
                batch["video_features"].to(device_t),
            )
            for t in task_names:
                all_preds[t].extend(outputs[t].cpu().numpy().flatten())
                all_labels[t].extend(batch["labels"][t].numpy().flatten())

    results = {}
    for t in task_names:
        lbls, prds = np.array(all_labels[t]), np.array(all_preds[t])
        results[f"auc_{t}"] = compute_auc(lbls, prds)
        results[f"logloss_{t}"] = compute_logloss(lbls, prds)
    return results
