import os
import pickle
import glob
import pandas as pd
import numpy as np
from sklearn.preprocessing import LabelEncoder, MinMaxScaler

def load_and_merge_logs(raw_data_dir, max_total_rows=200000):
    """Load all log CSV files and merge into one DataFrame."""
    log_files = []
    rand_files = glob.glob(os.path.join(raw_data_dir, "log_random_*.csv"))
    log_files.extend(rand_files)
    std_files = glob.glob(os.path.join(raw_data_dir, "log_standard_*.csv"))
    log_files.extend(std_files)

    dfs = []
    total_rows = 0
    for f in log_files:
        remaining = max_total_rows - total_rows
        if remaining <= 0:
            break
        df = pd.read_csv(f, nrows=remaining)
        dfs.append(df)
        total_rows += len(df)
    combined = pd.concat(dfs, ignore_index=True)
    combined["date"] = combined["date"].astype(int)
    combined = combined.sort_values("date").reset_index(drop=True)
    print(f"Loaded {len(combined)} log rows (capped at {max_total_rows})")
    return combined

_STAT_COLS = [
    "counts", "show_cnt", "play_cnt", "play_duration",
    "complete_play_cnt", "valid_play_cnt", "like_cnt", "comment_cnt",
    "share_cnt", "collect_cnt", "follow_cnt",
]


def _build_stat_parquet(raw_data_dir, parquet_path, cols, chunksize):
    """Convert raw statistic CSVs to a single compressed parquet file.

    One-time operation: reads the 3 large CSV files (21+ GB total) in chunks,
    keeps only key columns, downcasts numerics, and writes a snappy-compressed
    parquet file (~600 MB on disk).
    """
    stat_files = sorted(glob.glob(os.path.join(raw_data_dir, "video_features_statistic_*.csv")))
    read_cols = ["video_id"] + [c for c in cols if c != "video_id"]

    all_chunks = []
    total = 0
    for f in stat_files:
        for chunk in pd.read_csv(f, chunksize=chunksize, usecols=lambda c: c in read_cols):
            keep = [c for c in read_cols if c in chunk.columns]
            chunk = chunk[keep]
            for c in keep:
                if c != "video_id":
                    chunk[c] = pd.to_numeric(chunk[c], downcast="float")
            all_chunks.append(chunk)
            total += len(chunk)

    stats = pd.concat(all_chunks, ignore_index=True)
    if stats["video_id"].duplicated().any():
        stats = stats.groupby("video_id", as_index=False).first()

    stats.to_parquet(parquet_path, index=False, compression="snappy")
    size_mb = os.path.getsize(parquet_path) / 1024**2
    print(f"Built stat parquet cache: {parquet_path} "
          f"({len(stats)} videos, {len(stats.columns)-1} cols, {size_mb:.0f} MB)")


def load_video_statistic_features(raw_data_dir, video_ids=None, stat_cols=None, chunksize=100000):
    """Load video statistic features for all videos using parquet cache.

    First run converts the 3 large CSV files (21+ GB) into a single compressed
    parquet file. Subsequent runs load the parquet directly.
    Optionally filters to only requested video_ids.
    """
    if stat_cols is None:
        stat_cols = list(_STAT_COLS)

    stat_files = sorted(glob.glob(os.path.join(raw_data_dir, "video_features_statistic_*.csv")))
    if not stat_files:
        print("Warning: No statistic files found, skipping stat features.")
        return None

    parquet_path = os.path.join(raw_data_dir, "video_stat_features.parquet")

    # One-time: build parquet cache from raw CSVs
    if not os.path.exists(parquet_path):
        _build_stat_parquet(raw_data_dir, parquet_path, stat_cols, chunksize)

    if video_ids is not None:
        import pyarrow.parquet as pq
        video_id_list = sorted(set(video_ids))
        filters = [("video_id", "in", video_id_list)]
        table = pq.read_table(parquet_path, filters=filters)
        stats = table.to_pandas()
    else:
        stats = pd.read_parquet(parquet_path)

    n_cols = len(stats.columns) - 1
    print(f"Loaded statistic features: {len(stats)} videos, {n_cols} stat columns")
    return stats


def load_and_merge_video_features(raw_data_dir, video_ids=None, max_per_file=50000, stat_chunksize=100000):
    """Load video basic features and statistic features.

    Returns (basic_df, stat_df) tuple. Basic features filtered to requested video_ids.
    Stat features use parquet cache with pushdown filtering.
    """
    basic_cols = ["video_id", "video_duration", "server_width", "server_height", "tag", "music_type"]
    basic_path = os.path.join(raw_data_dir, "video_features_basic_27k.csv")

    if video_ids is not None:
        video_id_set = set(video_ids)
        chunks = []
        for chunk in pd.read_csv(basic_path, usecols=basic_cols, chunksize=500000):
            chunk = chunk[chunk["video_id"].isin(video_id_set)]
            if len(chunk) > 0:
                chunks.append(chunk)
        basic = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame(columns=basic_cols)
    else:
        basic = pd.read_csv(basic_path, usecols=basic_cols)

    stat = None
    if video_ids is not None:
        stat = load_video_statistic_features(raw_data_dir, video_ids, chunksize=stat_chunksize)

    return (basic, stat)


def merge_features_to_logs(logs, user_feats, video_feats):
    """Merge user and video features into logs DataFrame.

    video_feats can be either a single DataFrame or a (basic, stat) tuple.
    When a tuple, the two are joined separately to avoid creating a large
    32M x 17 intermediate DataFrame.
    """
    df = pd.merge(logs, user_feats, on="user_id", how="left")
    if isinstance(video_feats, tuple):
        basic, stat = video_feats
        df = pd.merge(df, basic, on="video_id", how="left")
        if stat is not None:
            df = pd.merge(df, stat, on="video_id", how="left")
    else:
        df = pd.merge(df, video_feats, on="video_id", how="left")
    return df

def temporal_split(df, train_ratio=0.7):
    """Split by time: first train_ratio% dates for train, rest for test."""
    df = df.sort_values("date").reset_index(drop=True)
    unique_dates = sorted(df["date"].unique())
    split_idx = int(len(unique_dates) * train_ratio)
    split_idx = min(split_idx, len(unique_dates) - 1)
    split_date = unique_dates[split_idx]
    train_df = df[df["date"] < split_date].copy()
    test_df = df[df["date"] >= split_date].copy()
    return train_df, test_df


def build_user_sequences(df, max_seq_len=20):
    """Build causal user behavior sequences for DIN.

    For each row, collects the user's last `max_seq_len` interactions
    that occurred BEFORE this row (sorted by date). No future leakage.

    Returns:
        seqs: np.ndarray (N, max_seq_len) padded video_id_encoded
        mask: np.ndarray (N, max_seq_len) 1=valid, 0=padding
    """
    df = df.sort_values(["user_id_encoded", "date"]).reset_index(drop=True)

    uids = df["user_id_encoded"].values
    vids = df["video_id_encoded"].values
    n = len(df)

    seqs = np.zeros((n, max_seq_len), dtype=np.int64)
    masks = np.zeros((n, max_seq_len), dtype=np.float32)

    # Per-user position tracking
    user_positions = {}  # user_id -> list of (row_idx, video_id)

    for i in range(n):
        uid = int(uids[i])
        vid = int(vids[i])

        if uid not in user_positions:
            user_positions[uid] = []

        # Build sequence from previous interactions (exclude current)
        hist = user_positions[uid][-max_seq_len:]
        seq_len = len(hist)
        for t, (_, past_vid) in enumerate(hist):
            seqs[i, t] = past_vid
            masks[i, t] = 1.0

        # Record current interaction for future rows
        user_positions[uid].append((i, vid))

    return seqs, masks


def preprocess_features(train_df, test_df, user_feats, video_feats, max_seq_len=20):
    """Encode features, normalize, and prepare for model training."""
    # Merge features
    train = merge_features_to_logs(train_df, user_feats, video_feats).copy()
    test = merge_features_to_logs(test_df, user_feats, video_feats).copy()

    encoders = {}
    feature_info = {}
    feature_info["max_seq_len"] = max_seq_len

    # --- Target encoding: per-video and per-user CTR from training data ---
    # Computed ONLY from training period to avoid leakage into test
    global_ctr = train["is_click"].mean()
    smoothing = 50  # Bayesian smoothing factor

    # Per-video stats from training
    video_stats = train.groupby("video_id")["is_click"].agg(["sum", "count"])
    video_stats["ctr"] = (video_stats["sum"] + smoothing * global_ctr) / (
        video_stats["count"] + smoothing)
    video_stats["impression"] = video_stats["count"]
    video_ctr_map = video_stats["ctr"].to_dict()
    video_imp_map = video_stats["impression"].to_dict()

    # Per-user stats from training
    user_stats = train.groupby("user_id")["is_click"].agg(["sum", "count"])
    user_stats["ctr"] = (user_stats["sum"] + smoothing * global_ctr) / (
        user_stats["count"] + smoothing)
    user_stats["impression"] = user_stats["count"]
    user_ctr_map = user_stats["ctr"].to_dict()
    user_imp_map = user_stats["impression"].to_dict()

    for df in [train, test]:
        df["video_ctr_te"] = df["video_id"].map(video_ctr_map).fillna(global_ctr)
        df["video_imp_te"] = np.log1p(df["video_id"].map(video_imp_map).fillna(0))
        df["user_ctr_te"] = df["user_id"].map(user_ctr_map).fillna(global_ctr)
        df["user_imp_te"] = np.log1p(df["user_id"].map(user_imp_map).fillna(0))

    target_enc_cols = ["video_ctr_te", "video_imp_te", "user_ctr_te", "user_imp_te"]
    feature_info["target_enc_cols"] = target_enc_cols
    # Save maps for chunked preprocessing
    encoders["video_ctr_map"] = video_ctr_map
    encoders["video_imp_map"] = video_imp_map
    encoders["user_ctr_map"] = user_ctr_map
    encoders["user_imp_map"] = user_imp_map
    encoders["global_ctr"] = global_ctr

    # --- Temporal features from date ---
    train_date = pd.to_datetime(train["date"].astype(str), format="%Y%m%d")
    test_date = pd.to_datetime(test["date"].astype(str), format="%Y%m%d")
    first_date = train_date.min()

    train["date_dow"] = train_date.dt.dayofweek.values  # 0=Mon..6=Sun
    test["date_dow"] = test_date.dt.dayofweek.values
    train["date_is_weekend"] = (train["date_dow"] >= 5).astype(int).values
    test["date_is_weekend"] = (test["date_dow"] >= 5).astype(int).values
    train["date_days"] = (train_date - first_date).dt.days.values
    test["date_days"] = (test_date - first_date).dt.days.values

    temporal_cols = ["date_dow", "date_is_weekend", "date_days"]
    feature_info["temporal_cols"] = temporal_cols
    # Save first_date for chunked processing
    encoders["first_date_str"] = first_date.strftime("%Y%m%d")

    # --- ID Encoding ---

    # Encode user_id and video_id
    user_le = LabelEncoder()
    video_le = LabelEncoder()

    all_user_ids = pd.concat([train["user_id"], test["user_id"]])
    all_video_ids = pd.concat([train["video_id"], test["video_id"]])

    user_le.fit(all_user_ids)
    video_le.fit(all_video_ids)

    train["user_id_encoded"] = user_le.transform(train["user_id"])
    test["user_id_encoded"] = user_le.transform(test["user_id"])
    train["video_id_encoded"] = video_le.transform(train["video_id"])
    test["video_id_encoded"] = video_le.transform(test["video_id"])

    encoders["user_le"] = user_le
    encoders["video_le"] = video_le
    feature_info["num_users"] = len(user_le.classes_)
    feature_info["num_videos"] = len(video_le.classes_)

    # User onehot features (dynamically detect columns with onehot_feat prefix)
    onehot_cols = [c for c in train.columns if c.startswith("onehot_feat")]
    onehot_cols = [c for c in onehot_cols if c in train.columns]
    for col in onehot_cols:
        train[col] = train[col].fillna(0).astype(int)
        test[col] = test[col].fillna(0).astype(int)

    # Numerical user features to normalize
    user_num_cols = ["follow_user_num", "fans_user_num", "friend_user_num", "register_days"]
    user_num_cols = [c for c in user_num_cols if c in train.columns]
    # Add target encoding features (user-side)
    user_num_cols += ["user_ctr_te", "user_imp_te"]
    # Add temporal features (describe interaction context)
    user_num_cols += ["date_dow", "date_is_weekend", "date_days"]

    # Video numerical features
    video_num_cols = ["video_duration", "server_width", "server_height"]
    video_num_cols = [c for c in video_num_cols if c in train.columns]
    # Add target encoding features (video-side)
    video_num_cols += ["video_ctr_te", "video_imp_te"]

    # Video statistic features (counts, ratios)
    stat_cols = ["counts", "show_cnt", "play_cnt", "play_duration", "complete_play_cnt",
                 "valid_play_cnt", "like_cnt", "comment_cnt", "share_cnt", "collect_cnt", "follow_cnt"]
    stat_cols = [c for c in stat_cols if c in train.columns]

    # Apply log1p + MinMax to numerical columns
    all_num_cols = user_num_cols + video_num_cols + stat_cols
    scaler = MinMaxScaler()

    # log1p transform for skewed features
    log_cols = stat_cols
    for col in log_cols:
        train[col] = np.log1p(train[col].clip(lower=0))
        test[col] = np.log1p(test[col].clip(lower=0))

    # Fit scaler on train, transform both
    train_scaled = scaler.fit_transform(train[all_num_cols].fillna(0))
    test_scaled = scaler.transform(test[all_num_cols].fillna(0))

    for i, col in enumerate(all_num_cols):
        train[f"{col}_norm"] = train_scaled[:, i]
        test[f"{col}_norm"] = test_scaled[:, i]

    encoders["scaler"] = scaler
    encoders["all_num_cols"] = all_num_cols
    feature_info["user_num_cols"] = user_num_cols
    feature_info["video_num_cols"] = video_num_cols
    feature_info["stat_cols"] = stat_cols
    feature_info["onehot_cols"] = onehot_cols

    # Build final feature columns
    user_feat_cols = onehot_cols + [f"{c}_norm" for c in user_num_cols]
    video_feat_cols = [f"{c}_norm" for c in video_num_cols + stat_cols]

    # Add tag and music_type as categorical embeddings
    for col in ["tag", "music_type"]:
        if col in train.columns:
            le = LabelEncoder()
            all_vals = pd.concat([train[col], test[col]]).fillna(-1).astype(str)
            le.fit(all_vals)
            train[f"{col}_encoded"] = le.transform(train[col].fillna(-1).astype(str))
            test[f"{col}_encoded"] = le.transform(test[col].fillna(-1).astype(str))
            encoders[f"{col}_le"] = le
            video_feat_cols.append(f"{col}_encoded")
            feature_info[f"{col}_nunique"] = len(le.classes_)

    feature_info["user_feat_cols"] = user_feat_cols
    feature_info["video_feat_cols"] = video_feat_cols

    # --- Cross features: user-video interactions ---
    # These capture non-linear interactions between user and video characteristics
    cross_pairs = [
        ("user_ctr_te_norm", "video_ctr_te_norm"),
        ("user_imp_te_norm", "video_imp_te_norm"),
        ("user_ctr_te_norm", "video_imp_te_norm"),
        ("user_imp_te_norm", "video_ctr_te_norm"),
    ]
    cross_cols = []
    for u_col, v_col in cross_pairs:
        if u_col in train.columns and v_col in train.columns:
            col_name = f"cross_{u_col}_{v_col}"
            train[col_name] = train[u_col] * train[v_col]
            test[col_name] = test[u_col] * test[v_col]
            cross_cols.append(col_name)

    user_feat_cols += cross_cols  # add cross features to user side
    feature_info["cross_cols"] = cross_cols
    feature_info["user_feat_cols"] = user_feat_cols
    feature_info["user_feat_dim"] = len(user_feat_cols)
    feature_info["video_feat_dim"] = len(video_feat_cols)

    # --- Build user behavior sequences for DIN ---
    train_seqs, train_seq_mask = build_user_sequences(train, max_seq_len=max_seq_len)
    test_seqs, test_seq_mask = build_user_sequences(test, max_seq_len=max_seq_len)
    feature_info["has_sequences"] = True

    # Drop rows where is_click is NaN (shouldn't happen, but be safe)
    train = train.dropna(subset=["is_click"])
    test = test.dropna(subset=["is_click"])

    return train, test, encoders, feature_info, train_seqs, train_seq_mask, test_seqs, test_seq_mask

def save_processed_data(output_dir, train_df, test_df, encoders, feature_info,
                        train_seqs=None, train_seq_mask=None,
                        test_seqs=None, test_seq_mask=None):
    """Save processed data to pickle files."""
    os.makedirs(output_dir, exist_ok=True)
    train_df.to_pickle(os.path.join(output_dir, "train.pkl"))
    test_df.to_pickle(os.path.join(output_dir, "test.pkl"))
    with open(os.path.join(output_dir, "encoders.pkl"), "wb") as f:
        pickle.dump(encoders, f)
    with open(os.path.join(output_dir, "feature_info.pkl"), "wb") as f:
        pickle.dump(feature_info, f)
    if train_seqs is not None:
        np.save(os.path.join(output_dir, "train_seqs.npy"), train_seqs)
        np.save(os.path.join(output_dir, "train_seq_mask.npy"), train_seq_mask)
        np.save(os.path.join(output_dir, "test_seqs.npy"), test_seqs)
        np.save(os.path.join(output_dir, "test_seq_mask.npy"), test_seq_mask)

def load_processed_data(processed_dir):
    """Load processed data from pickle files."""
    train = pd.read_pickle(os.path.join(processed_dir, "train.pkl"))
    test = pd.read_pickle(os.path.join(processed_dir, "test.pkl"))
    with open(os.path.join(processed_dir, "encoders.pkl"), "rb") as f:
        encoders = pickle.load(f)
    with open(os.path.join(processed_dir, "feature_info.pkl"), "rb") as f:
        feature_info = pickle.load(f)
    result = {"train": train, "test": test, "encoders": encoders, "feature_info": feature_info}
    seq_path = os.path.join(processed_dir, "train_seqs.npy")
    if os.path.exists(seq_path):
        result["train_seqs"] = np.load(seq_path)
        result["train_seq_mask"] = np.load(os.path.join(processed_dir, "train_seq_mask.npy"))
        result["test_seqs"] = np.load(seq_path.replace("train", "test"))
        result["test_seq_mask"] = np.load(os.path.join(processed_dir, "test_seq_mask.npy"))
    return result


def _get_log_files(raw_data_dir):
    """Return sorted list of all log CSV files."""
    log_files = []
    log_files.extend(sorted(glob.glob(os.path.join(raw_data_dir, "log_random_*.csv"))))
    log_files.extend(sorted(glob.glob(os.path.join(raw_data_dir, "log_standard_*.csv"))))
    return log_files


def _process_chunk(chunk, user_feats_idx, video_basic_idx, video_stat_idx,
                   encoders, feature_info):
    """Process one chunk: merge features, encode, normalize. Returns clean DataFrame."""
    # Merge user features
    chunk = chunk.join(user_feats_idx, on="user_id", how="left")

    # Merge video basic features
    chunk = chunk.join(video_basic_idx, on="video_id", how="left")

    # Merge video stat features (no overlap with basic — basic has duration/dimensions,
    # stat has engagement counts — so simple join is safe)
    if video_stat_idx is not None:
        chunk = chunk.join(video_stat_idx, on="video_id", how="left")

    # Apply target encoding from training-data maps
    global_ctr = encoders.get("global_ctr", 0.17)
    chunk["video_ctr_te"] = chunk["video_id"].map(
        encoders.get("video_ctr_map", {})).fillna(global_ctr)
    chunk["video_imp_te"] = np.log1p(chunk["video_id"].map(
        encoders.get("video_imp_map", {})).fillna(0))
    chunk["user_ctr_te"] = chunk["user_id"].map(
        encoders.get("user_ctr_map", {})).fillna(global_ctr)
    chunk["user_imp_te"] = np.log1p(chunk["user_id"].map(
        encoders.get("user_imp_map", {})).fillna(0))

    # Temporal features from date
    chunk_date = pd.to_datetime(chunk["date"].astype(str), format="%Y%m%d")
    first_date = pd.to_datetime(encoders.get("first_date_str", "20220422"), format="%Y%m%d")
    chunk["date_dow"] = chunk_date.dt.dayofweek.values
    chunk["date_is_weekend"] = (chunk["date_dow"] >= 5).astype(int).values
    chunk["date_days"] = (chunk_date - first_date).dt.days.values

    # Encode IDs
    chunk["user_id_encoded"] = encoders["user_le"].transform(
        chunk["user_id"].fillna(chunk["user_id"].iloc[0]))
    chunk["video_id_encoded"] = encoders["video_le"].transform(
        chunk["video_id"].fillna(chunk["video_id"].iloc[0]))

    # Onehot features
    for col in feature_info.get("onehot_cols", []):
        if col in chunk.columns:
            chunk[col] = chunk[col].fillna(0).astype(int)

    # log1p stat columns
    for col in feature_info.get("stat_cols", []):
        if col in chunk.columns:
            chunk[col] = np.log1p(chunk[col].fillna(0).clip(lower=0))

    # Apply scaler
    all_num_cols = encoders.get("all_num_cols", [])
    all_num_cols = [c for c in all_num_cols if c in chunk.columns]
    if all_num_cols:
        num_data = chunk[all_num_cols].fillna(0).values
        num_scaled = encoders["scaler"].transform(num_data)
        for i, col in enumerate(all_num_cols):
            chunk[f"{col}_norm"] = num_scaled[:, i]

    # Tag and music_type encoding
    for col in ["tag", "music_type"]:
        if col in chunk.columns and f"{col}_le" in encoders:
            vals = chunk[col].fillna(-1).astype(str)
            chunk[f"{col}_encoded"] = encoders[f"{col}_le"].transform(vals)

    # Keep only needed columns
    keep = ["user_id_encoded", "video_id_encoded", "is_click"]
    keep += [c for c in feature_info["user_feat_cols"] if c in chunk.columns]
    keep += [c for c in feature_info["video_feat_cols"] if c in chunk.columns]

    # Cross features (same pairs as in preprocess_features)
    cross_pairs = [
        ("user_ctr_te_norm", "video_ctr_te_norm"),
        ("user_imp_te_norm", "video_imp_te_norm"),
        ("user_ctr_te_norm", "video_imp_te_norm"),
        ("user_imp_te_norm", "video_ctr_te_norm"),
    ]
    for u_col, v_col in cross_pairs:
        if u_col in chunk.columns and v_col in chunk.columns:
            col_name = f"cross_{u_col}_{v_col}"
            chunk[col_name] = chunk[u_col] * chunk[v_col]
            keep.append(col_name)

    return chunk[keep].dropna(subset=["is_click"])


def chunked_preprocess(raw_data_dir, output_dir, user_feats, video_basic, video_stat,
                       encoders, feature_info, split_date, chunksize=100000,
                       max_rows=None):
    """Process all log data in chunks, save train/test parquet files.

    Reads every log CSV file in chunks, merges with pre-loaded features,
    applies transforms using fitted encoders, and writes processed chunks
    to compressed parquet files in output_dir/train_chunks/ and test_chunks/.
    """
    log_files = _get_log_files(raw_data_dir)

    train_dir = os.path.join(output_dir, "train_chunks")
    test_dir = os.path.join(output_dir, "test_chunks")
    os.makedirs(train_dir, exist_ok=True)
    os.makedirs(test_dir, exist_ok=True)

    # Build indexed feature DataFrames for fast joins
    user_feats_idx = user_feats.set_index("user_id")
    video_basic_idx = video_basic.set_index("video_id")
    video_stat_idx = video_stat.set_index("video_id") if video_stat is not None else None

    train_count = 0
    test_count = 0
    total_rows = 0

    for f in log_files:
        for chunk in pd.read_csv(f, chunksize=chunksize):
            if max_rows and total_rows >= max_rows:
                break

            chunk["date"] = chunk["date"].astype(int)

            train_chunk = chunk[chunk["date"] < split_date]
            test_chunk = chunk[chunk["date"] >= split_date]

            if len(train_chunk) > 0:
                processed = _process_chunk(train_chunk, user_feats_idx,
                                           video_basic_idx, video_stat_idx,
                                           encoders, feature_info)
                if len(processed) > 0:
                    path = os.path.join(train_dir, f"chunk_{train_count:06d}.parquet")
                    processed.to_parquet(path, index=False)
                    train_count += 1

            if len(test_chunk) > 0:
                processed = _process_chunk(test_chunk, user_feats_idx,
                                           video_basic_idx, video_stat_idx,
                                           encoders, feature_info)
                if len(processed) > 0:
                    path = os.path.join(test_dir, f"chunk_{test_count:06d}.parquet")
                    processed.to_parquet(path, index=False)
                    test_count += 1

            total_rows += len(chunk)
            if total_rows % 5000000 == 0:
                print(f"  Processed {total_rows / 1e6:.0f}M log rows "
                      f"({train_count} train chunks, {test_count} test chunks)")

            if max_rows and total_rows >= max_rows:
                break

    print(f"Chunked preprocess complete: {total_rows} rows, "
          f"{train_count} train chunks, {test_count} test chunks")
    return train_dir, test_dir


def fit_encoders_on_sample(raw_data_dir, user_feats, video_feats,
                           train_ratio=0.7, sample_rows=500000):
    """Fit encoders and scalers on a sample of data.

    Returns (encoders, feature_info, split_date) that can be used by
    chunked_preprocess for processing all data.
    """
    logs = load_and_merge_logs(raw_data_dir, max_total_rows=sample_rows)
    train_df, test_df = temporal_split(logs, train_ratio=train_ratio)

    unique_dates = sorted(logs["date"].unique())
    split_idx = int(len(unique_dates) * train_ratio)
    split_idx = min(split_idx, len(unique_dates) - 1)
    split_date = unique_dates[split_idx]

    result = preprocess_features(train_df, test_df, user_feats, video_feats)
    _, _, encoders, feature_info = result[:4]

    return encoders, feature_info, split_date
