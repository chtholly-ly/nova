import os
import glob
import torch
import numpy as np
import pandas as pd
from torch.utils.data import Dataset, IterableDataset

from src.model.neumf import TASK_NAMES

_TASK_LABEL_COLS = {"click": "is_click", "long_view": "long_view", "like": "is_like"}


class CTRDataset(Dataset):
    """PyTorch Dataset for multi-task engagement prediction (in-memory)."""

    def __init__(self, df, feature_info, task_names=None, seqs=None, seq_mask=None):
        self.df = df.reset_index(drop=True)
        self.feature_info = feature_info
        self.user_feat_cols = feature_info.get("user_feat_cols", [])
        self.video_feat_cols = feature_info.get("video_feat_cols", [])
        self.has_sequences = feature_info.get("has_sequences", False) and seqs is not None
        if task_names is None:
            task_names = TASK_NAMES
        self.task_names = list(task_names)

        # Pre-extract columns as numpy arrays
        self.user_ids = df["user_id_encoded"].values.astype(np.int64)
        self.video_ids = df["video_id_encoded"].values.astype(np.int64)
        self.user_feat_vals = df[self.user_feat_cols].values.astype(np.float32)
        self.video_feat_vals = df[self.video_feat_cols].values.astype(np.float32)

        # Behavior sequences for DIN
        self.seqs = seqs
        self.seq_mask = seq_mask

        # Multi-task labels
        self.labels = {}
        for name in self.task_names:
            col = _TASK_LABEL_COLS.get(name, "is_click")
            self.labels[name] = df[col].values.astype(np.float32)

    def __len__(self):
        return len(self.df)

    def __getitem__(self, idx):
        sample = {
            "user_id": torch.tensor(self.user_ids[idx], dtype=torch.long),
            "video_id": torch.tensor(self.video_ids[idx], dtype=torch.long),
            "user_features": torch.tensor(self.user_feat_vals[idx], dtype=torch.float),
            "video_features": torch.tensor(self.video_feat_vals[idx], dtype=torch.float),
            "labels": {t: torch.tensor(self.labels[t][idx], dtype=torch.float)
                       for t in self.task_names},
        }
        if self.has_sequences:
            sample["history_video_ids"] = torch.tensor(self.seqs[idx], dtype=torch.long)
            sample["history_mask"] = torch.tensor(self.seq_mask[idx], dtype=torch.float)
        return sample


class ParquetCTRDataset(IterableDataset):
    """Streaming dataset that reads preprocessed parquet chunks on-the-fly.

    Designed for training on datasets too large to fit in memory.
    Shuffles chunks and uses a buffer for sample-level randomization.
    """

    def __init__(self, chunk_dir, feature_info, shuffle=True, buffer_size=10000,
                 task_names=None):
        self.chunk_files = sorted(glob.glob(os.path.join(chunk_dir, "*.parquet")))
        self.feature_info = feature_info
        self.shuffle = shuffle
        self.buffer_size = buffer_size
        self.user_feat_cols = feature_info.get("user_feat_cols", [])
        self.video_feat_cols = feature_info.get("video_feat_cols", [])
        self.user_id_col = "user_id_encoded"
        self.video_id_col = "video_id_encoded"
        if task_names is None:
            task_names = TASK_NAMES
        self.task_names = list(task_names)

    @property
    def n_chunks(self):
        return len(self.chunk_files)

    def _row_to_tensor(self, row):
        labels = {}
        for name in self.task_names:
            col = _TASK_LABEL_COLS.get(name, "is_click")
            labels[name] = torch.tensor(float(row[col]), dtype=torch.float)

        return {
            "user_id": torch.tensor(int(row[self.user_id_col]), dtype=torch.long),
            "video_id": torch.tensor(int(row[self.video_id_col]), dtype=torch.long),
            "user_features": torch.tensor(
                row[self.user_feat_cols].values.astype(float), dtype=torch.float
            ),
            "video_features": torch.tensor(
                row[self.video_feat_cols].values.astype(float), dtype=torch.float
            ),
            "labels": labels,
        }

    def __iter__(self):
        files = self.chunk_files.copy()
        if self.shuffle:
            np.random.shuffle(files)

        buffer = []
        for f in files:
            chunk = pd.read_parquet(f)
            n = len(chunk)
            order = np.random.permutation(n) if self.shuffle else range(n)

            for i in order:
                sample = self._row_to_tensor(chunk.iloc[i])
                if self.shuffle and self.buffer_size > 0:
                    buffer.append(sample)
                    if len(buffer) >= self.buffer_size:
                        j = np.random.randint(len(buffer))
                        yield buffer[j]
                        buffer[j] = buffer[-1]
                        buffer.pop()
                else:
                    yield sample

        # Drain remaining buffer
        while buffer:
            j = np.random.randint(len(buffer))
            yield buffer[j]
            buffer[j] = buffer[-1]
            buffer.pop()


def get_dataloader(dataset, batch_size=1024, shuffle=True, num_workers=0):
    """Create a DataLoader, handling both map-style and iterable datasets."""
    is_iterable = isinstance(dataset, IterableDataset)
    return torch.utils.data.DataLoader(
        dataset,
        batch_size=batch_size,
        shuffle=shuffle if not is_iterable else False,
        num_workers=num_workers,
    )
