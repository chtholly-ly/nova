"""Main pipeline: preprocess -> train -> evaluate -> recommend.

Modes:
  - Full training (default):  preprocess + train from scratch
  - Incremental training:     fine-tune existing checkpoint on new data

Set `incremental.enabled: true` in config.yaml to run incremental mode.
Or pass `--incremental` as the first CLI argument.
"""
import os
import sys
import glob
import yaml


def main():
    # Check CLI for --incremental flag
    incremental_mode = "--incremental" in sys.argv
    config_path = "config.yaml"

    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    # Config file can also enable incremental mode
    if config.get("incremental", {}).get("enabled", False):
        incremental_mode = True

    raw_dir = config["data"]["raw_data_dir"]
    processed_dir = config["data"]["processed_dir"]
    full_data = config["preprocessing"].get("full_data", False)

    # ==================================================================
    # Incremental training path
    # ==================================================================
    if incremental_mode:
        print("=" * 50)
        print("Running INCREMENTAL training mode")
        print("=" * 50)

        from src.train import train_incremental

        new_data_path = config.get("incremental", {}).get("new_data_path", None)
        model, trainer, history = train_incremental(config_path, new_data_path)

        # Plot training curves
        from src.visualize import plot_training_curves
        plot_training_curves(history, save_dir=config["data"]["checkpoint_dir"])

        # Evaluate
        print("\n" + "=" * 50)
        print("Evaluating fine-tuned model...")
        print("=" * 50)

        import pickle
        with open(os.path.join(processed_dir, "feature_info.pkl"), "rb") as f:
            feature_info = pickle.load(f)

        from src.data.dataset import CTRDataset, get_dataloader
        from src.data.preprocess import load_processed_data

        # Load the test data that was just processed during incremental training
        # We need to re-use the test set produced by train_incremental
        # For now, load processed test data if available, else use train_incremental's
        # internal test set via the returned trainer
        processed = load_processed_data(processed_dir)
        test_df = processed["test"]
        feature_info_orig = processed["feature_info"]
        test_seqs = processed.get("test_seqs")
        test_mask = processed.get("test_seq_mask")
        test_dataset = CTRDataset(test_df, feature_info_orig,
                                  seqs=test_seqs, seq_mask=test_mask)
        test_loader = get_dataloader(test_dataset, batch_size=1024, shuffle=False)

        metrics = trainer.evaluate(test_loader)
        print("Test Metrics (on original test set):")
        for k, v in metrics.items():
            tag = k.replace("auc_", "").upper() if k.startswith("auc_") else k.upper()
            print(f"  {tag}: {v:.4f}")

        # Also evaluate on new data's test split if available
        # (train_incremental already evaluated during training)

        print("\nIncremental training pipeline complete!")
        return

    # ==================================================================
    # Full training path (original flow)
    # ==================================================================

    # ---------------------------------------------------------------
    # Step 1: Preprocess data
    # ---------------------------------------------------------------
    print("=" * 50)
    print("Step 1: Preprocessing data...")
    print("=" * 50)

    from src.data.preprocess import (
        load_and_merge_logs,
        load_and_merge_video_features,
        preprocess_features,
        save_processed_data,
        load_processed_data,
        chunked_preprocess,
        fit_encoders_on_sample,
        temporal_split,
    )

    # Load user features (small, always in memory)
    import pandas as pd
    print("Loading user features...")
    user_feats = pd.read_csv(os.path.join(raw_dir, "user_features_27k.csv"))
    print(f"Total users: {len(user_feats)}")

    use_stat = config["preprocessing"].get("use_stat_features", True)
    stat_chunksize = config["preprocessing"].get("stat_chunksize", 100000)

    if full_data:
        # ---- Full-data mode: fit encoders on sample, process all data in chunks ----
        print("\n[Full-data mode] Fitting encoders on sample...")
        sample_rows = config["preprocessing"].get("sample_rows", 500000)

        # Load video features (needed for encoder fitting)
        sample_logs = load_and_merge_logs(raw_dir, max_total_rows=sample_rows)
        video_ids = sample_logs["video_id"].unique() if use_stat else None
        video_feats = load_and_merge_video_features(
            raw_dir, video_ids=video_ids, stat_chunksize=stat_chunksize)

        encoders, feature_info, split_date = fit_encoders_on_sample(
            raw_dir, user_feats, video_feats,
            train_ratio=config["preprocessing"]["train_ratio"],
            sample_rows=sample_rows)

        print(f"Split date: {split_date}")
        print(f"User feat dim: {feature_info['user_feat_dim']}")
        print(f"Video feat dim: {feature_info['video_feat_dim']}")

        # Save encoders for later use
        import pickle
        os.makedirs(processed_dir, exist_ok=True)
        with open(os.path.join(processed_dir, "encoders.pkl"), "wb") as f:
            pickle.dump(encoders, f)
        with open(os.path.join(processed_dir, "feature_info.pkl"), "wb") as f:
            pickle.dump(feature_info, f)
        with open(os.path.join(processed_dir, "split_date.txt"), "w") as f:
            f.write(str(split_date))

        # Now load video features for ALL videos (for full-data processing)
        print("\nLoading ALL video features for chunked processing...")
        all_video_ids = None  # Load all videos
        video_feats_all = load_and_merge_video_features(
            raw_dir, video_ids=all_video_ids, stat_chunksize=stat_chunksize)
        basic_all, stat_all = video_feats_all

        # Process ALL log data in chunks
        print("\nProcessing all log data in chunks...")
        max_rows = config["preprocessing"].get("max_log_rows", None)
        if max_rows == 0:
            max_rows = None  # 0 means no limit

        chunk_output_dir = os.path.join(processed_dir, "full_data")
        train_chunk_dir, test_chunk_dir = chunked_preprocess(
            raw_dir, chunk_output_dir, user_feats, basic_all, stat_all,
            encoders, feature_info, split_date,
            chunksize=config["preprocessing"].get("chunksize", 100000),
            max_rows=max_rows)

    else:
        # ---- Normal mode: load N rows, preprocess in memory ----
        print("Loading and merging logs...")
        max_log_rows = config["preprocessing"].get("max_log_rows", 200000)
        logs = load_and_merge_logs(raw_dir, max_total_rows=max_log_rows)
        print(f"Total logs: {len(logs)}")

        # Filter cold-start users: only keep users with enough interactions
        min_interactions = config["preprocessing"].get("min_user_interactions", 0)
        if min_interactions > 1:
            user_counts = logs["user_id"].value_counts()
            active_users = user_counts[user_counts >= min_interactions].index
            n_before = len(logs)
            logs = logs[logs["user_id"].isin(active_users)].copy()
            print(f"Filtered cold-start (<{min_interactions} interactions): "
                  f"{n_before} -> {len(logs)} rows, "
                  f"{len(user_counts)} -> {len(active_users)} users")

        print("Loading video features...")
        video_ids = logs["video_id"].unique() if use_stat else None
        video_feats = load_and_merge_video_features(
            raw_dir, video_ids=video_ids, stat_chunksize=stat_chunksize)
        basic, stat = video_feats if isinstance(video_feats, tuple) else (video_feats, None)
        print(f"Total videos (basic): {len(basic)}")

        print("Splitting data temporally...")
        train_df, test_df = temporal_split(
            logs, train_ratio=config["preprocessing"]["train_ratio"])
        print(f"Train: {len(train_df)}, Test: {len(test_df)}")

        print("Preprocessing features...")
        max_seq_len = config["model"].get("max_seq_len", 20)
        result = preprocess_features(train_df, test_df, user_feats, video_feats,
                                     max_seq_len=max_seq_len)
        train_processed, test_processed, encoders, feature_info = result[:4]
        train_seqs, train_mask, test_seqs, test_mask = result[4:]
        print(f"Train processed: {len(train_processed)}, "
              f"Test processed: {len(test_processed)}")
        print(f"User feat dim: {feature_info['user_feat_dim']}")
        print(f"Video feat dim: {feature_info['video_feat_dim']}")

        print("Saving processed data...")
        save_processed_data(
            processed_dir, train_processed, test_processed, encoders, feature_info,
            train_seqs, train_mask, test_seqs, test_mask)

    print("Preprocessing complete!")

    # ---------------------------------------------------------------
    # Step 2: Train model
    # ---------------------------------------------------------------
    print("\n" + "=" * 50)
    print("Step 2: Training model...")
    print("=" * 50)
    from src.train import train_full, train_streaming

    if full_data:
        model, trainer, history = train_streaming(config_path)
    else:
        model, trainer, history = train_full(config_path)

    # Plot training curves
    from src.visualize import plot_training_curves
    plot_training_curves(history, save_dir=config["data"]["checkpoint_dir"])

    # ---------------------------------------------------------------
    # Step 3: Evaluate
    # ---------------------------------------------------------------
    print("\n" + "=" * 50)
    print("Step 3: Evaluating (multi-task metrics)...")
    print("=" * 50)
    from src.data.dataset import CTRDataset, ParquetCTRDataset, get_dataloader

    if full_data:
        feature_info_path = os.path.join(processed_dir, "feature_info.pkl")
        with open(feature_info_path, "rb") as f:
            import pickle
            feature_info = pickle.load(f)
        test_chunk_dir = os.path.join(processed_dir, "full_data", "test_chunks")
        test_dataset = ParquetCTRDataset(test_chunk_dir, feature_info, shuffle=False)
    else:
        processed = load_processed_data(processed_dir)
        test_df = processed["test"]
        feature_info = processed["feature_info"]
        test_seqs = processed.get("test_seqs")
        test_mask = processed.get("test_seq_mask")
        test_dataset = CTRDataset(test_df, feature_info, seqs=test_seqs, seq_mask=test_mask)

    test_loader = get_dataloader(test_dataset, batch_size=1024, shuffle=False)

    metrics = trainer.evaluate(test_loader)
    print("Test Metrics:")
    for k, v in metrics.items():
        tag = k.replace("auc_", "").upper() if k.startswith("auc_") else k.upper()
        print(f"  {tag}: {v:.4f}")

    # Generate evaluation plots for click task
    from src.visualize import plot_evaluation_summary
    import torch
    click_preds, click_labels = [], []
    model.eval()
    with torch.no_grad():
        for batch in test_loader:
            device = next(model.parameters()).device
            model_kwargs = {}
            if "history_video_ids" in batch:
                model_kwargs["history_video_ids"] = batch["history_video_ids"].to(device)
                model_kwargs["history_mask"] = batch["history_mask"].to(device)
            outputs = model(
                batch["user_id"].to(device),
                batch["video_id"].to(device),
                batch["user_features"].to(device),
                batch["video_features"].to(device),
                **model_kwargs,
            )
            # Extract click predictions (multi-task or single model)
            if isinstance(outputs, dict):
                preds = outputs["click"]
                lbls = batch["labels"]["click"]
            else:
                preds = outputs
                lbls = batch["label"]
            click_preds.extend(preds.cpu().numpy().flatten())
            click_labels.extend(lbls.numpy().flatten())
    plot_evaluation_summary(click_labels, click_preds,
                            save_dir=config["data"]["checkpoint_dir"])

    # ---------------------------------------------------------------
    # Step 4: Evaluate recommendations (HitRate, NDCG)
    # ---------------------------------------------------------------
    print("\n" + "=" * 50)
    print("Step 4: Evaluating recommendation quality...")
    print("=" * 50)
    from src.evaluate import evaluate_recommendations

    if full_data:
        test_chunk_files = sorted(glob.glob(
            os.path.join(processed_dir, "full_data", "test_chunks", "*.parquet")))
        if test_chunk_files:
            test_df = pd.read_parquet(test_chunk_files[0])
        else:
            test_df = None
    else:
        processed = load_processed_data(processed_dir)
        test_df = processed["test"]

    if test_df is not None and len(test_df) > 0:
        rec_metrics = evaluate_recommendations(
            model, test_df, feature_info,
            device=config["training"]["device"],
            k_values=(5, 10, 20),
            num_neg_samples=100,
        )
        print("\nRecommendation Metrics:")
        for metric, value in rec_metrics.items():
            print(f"  {metric}: {value:.4f}")
    else:
        print("No test data available for recommendation evaluation.")

    print("\nPipeline complete!")


if __name__ == "__main__":
    main()
