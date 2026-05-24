import numpy as np
from src.evaluate import (
    compute_auc,
    compute_logloss,
    compute_hit_rate,
    compute_ndcg,
    evaluate_ctr,
    evaluate_top_n,
)

def test_compute_auc():
    labels = [0, 0, 1, 1]
    preds = [0.1, 0.2, 0.8, 0.9]
    auc = compute_auc(labels, preds)
    assert auc == 1.0

    random_preds = [0.5, 0.5, 0.5, 0.5]
    auc_rand = compute_auc(labels, random_preds)
    assert abs(auc_rand - 0.5) < 0.1

def test_compute_logloss():
    labels = [0, 1, 0, 1]
    preds = [0.1, 0.9, 0.1, 0.9]
    logloss = compute_logloss(labels, preds)
    assert logloss < 0.11

def test_compute_hit_rate():
    test_items = [0, 1, 2]
    predictions = [1, 2, 0]
    hit = compute_hit_rate(test_items, predictions, k=2)
    assert abs(hit - 2/3) < 0.01  # 2 of 3 items in top-2

    hit_k3 = compute_hit_rate(test_items, predictions, k=3)
    assert hit_k3 == 1.0  # all 3 items in top-3

def test_compute_ndcg():
    test_items = [1, 2]
    predictions = [1, 2, 0]
    ndcg = compute_ndcg(test_items, predictions, k=2)
    assert ndcg == 1.0

    predictions2 = [0, 1, 2]
    ndcg2 = compute_ndcg(test_items, predictions2, k=2)
    assert ndcg2 < 1.0

def test_evaluate_top_n():
    all_video_ids = list(range(10))
    test_video_ids = [1, 2, 3]
    pred_scores = {0: 0.1, 1: 0.9, 2: 0.8, 3: 0.7, 4: 0.6,
                   5: 0.5, 6: 0.4, 7: 0.3, 8: 0.2, 9: 0.05}
    results = evaluate_top_n(
        user_id=0,
        all_video_ids=all_video_ids,
        test_video_ids=test_video_ids,
        pred_scores=pred_scores,
        k=3,
        exclude_seen=True,
        seen_video_ids=[4, 5],
    )
    assert "hit_rate" in results
    assert "ndcg" in results