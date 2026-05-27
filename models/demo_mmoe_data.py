#!/usr/bin/env python
"""Shared demo data helpers for model-serving and incremental-training mocks.

The project does not run real online inference for the bundled models during
development. To keep the demo explainable, both ranking and fine-tuning use a
fixed 100-row sample from the MMoE training CSV and derive deterministic scores
from those rows.
"""

from __future__ import annotations

import csv
import hashlib
import math
import random
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
MMOE_DATA_PATHS = [
    ROOT / "MMoE" / "dataset" / "interaction.csv",
    ROOT / "MMoE" / "dataset" / "toy_dataset_processed.csv",
    ROOT / "MMoE" / "dataset" / "toy_dataset.csv",
]

_ROWS_CACHE: dict[int, list[dict[str, str]]] = {}
_SOURCE_CACHE: Path | None = None

try:
    csv.field_size_limit(sys.maxsize)
except OverflowError:
    csv.field_size_limit(2**31 - 1)


def load_demo_rows(limit: int = 100) -> list[dict[str, str]]:
    global _ROWS_CACHE, _SOURCE_CACHE
    cache_key = 0 if limit <= 0 else limit
    if cache_key in _ROWS_CACHE:
        rows = _ROWS_CACHE[cache_key]
        return rows if limit <= 0 else rows[:limit]

    for path in MMOE_DATA_PATHS:
        if not path.exists():
            continue
        rows = _read_rows(path, limit)
        if rows:
            _ROWS_CACHE[cache_key] = rows
            _SOURCE_CACHE = path
            return rows if limit <= 0 else rows[:limit]

    _ROWS_CACHE[cache_key] = []
    _SOURCE_CACHE = None
    return []


def demo_source_path() -> str:
    load_demo_rows()
    return str(_SOURCE_CACHE) if _SOURCE_CACHE else ""


def rank_with_demo_rows(stage: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    user_id = str(payload.get("userId") or payload.get("user_id") or "")
    top_n = int(payload.get("topN") or payload.get("top_k") or 20)
    candidates = payload.get("candidates") or []
    rows = load_demo_rows()

    ranked = []
    for index, item in enumerate(candidates):
        video_id = candidate_video_id(item)
        if not video_id:
            continue
        row = choose_demo_row(f"{stage}:{user_id}:{video_id}:{index}", rows)
        if row is None:
            continue
        score = score_from_row(row, f"{stage}:{user_id}:{video_id}") * stage_multiplier(stage)
        ranked.append({
            "videoId": video_id,
            "score": round(score, 6),
            "source": f"{stage}:mmoe-demo-row-{row.get('_demo_index', '0')}",
            "demoUserId": row.get("user_id"),
            "demoPid": row.get("pid") or row.get("video_id"),
            "demoClick": bool_value(row.get("click") or row.get("is_click")),
            "demoLike": bool_value(row.get("cvm_like") or row.get("is_like")),
        })

    ranked.sort(key=lambda row: row["score"], reverse=True)
    return ranked[:top_n]


def sample_training_rows(seed: str, min_rows: int = 20, max_rows: int = 30) -> list[dict[str, str]]:
    rows = [row for row in load_demo_rows() if is_valid_training_row(row)]
    if not rows:
        return []
    upper = max(min_rows, max_rows)
    count = min_rows + stable_int(seed, max(1, upper - min_rows + 1))
    count = min(count, len(rows))
    rng = random.Random(stable_int(f"sample:{seed}", 2**32))
    indexes = list(range(len(rows)))
    rng.shuffle(indexes)
    return [rows[index] for index in indexes[:count]]


def is_valid_training_row(row: dict[str, str]) -> bool:
    watch = number(row.get("watch_time") or row.get("play_time_ms"))
    duration = number(row.get("duration") or row.get("duration_ms"))
    if "play_time_ms" in row:
        watch = watch / 1000.0
    if "duration_ms" in row:
        duration = duration / 1000.0
    return duration > 0 and watch <= duration


def summarize_rows(rows: list[dict[str, str]]) -> dict[str, Any]:
    if not rows:
        return {
            "rows": 0,
            "clicks": 0,
            "likes": 0,
            "uniqueUsers": 0,
            "uniqueItems": 0,
            "avgWatchRatio": 0.0,
        }
    ratios = []
    for row in rows:
        duration = number(row.get("duration") or row.get("duration_ms"))
        watch = number(row.get("watch_time") or row.get("play_time_ms"))
        if "duration_ms" in row:
            duration = duration / 1000.0
        if "play_time_ms" in row:
            watch = watch / 1000.0
        if duration > 0:
            ratios.append(max(0.0, min(3.0, watch / duration)))
    return {
        "rows": len(rows),
        "clicks": sum(1 for row in rows if bool_value(row.get("click") or row.get("is_click"))),
        "likes": sum(1 for row in rows if bool_value(row.get("cvm_like") or row.get("is_like"))),
        "uniqueUsers": len({row.get("user_id") for row in rows if row.get("user_id")}),
        "uniqueItems": len({row.get("pid") or row.get("video_id") for row in rows if row.get("pid") or row.get("video_id")}),
        "avgWatchRatio": round(sum(ratios) / len(ratios), 4) if ratios else 0.0,
    }


def score_from_row(row: dict[str, str], seed: str = "") -> float:
    watch = number(row.get("watch_time") or row.get("play_time_ms"))
    duration = number(row.get("duration") or row.get("duration_ms"))
    if "play_time_ms" in row:
        watch = watch / 1000.0
    if "duration_ms" in row:
        duration = duration / 1000.0
    watch_ratio = max(0.0, min(3.0, watch / duration)) if duration > 0 else 0.0
    fans = max(0.0, number(row.get("author_fans_count")))

    score = 0.25
    score += min(2.0, watch_ratio) * 1.15
    score += min(1.0, math.log1p(fans) / 14.0)
    score += bool_value(row.get("click") or row.get("is_click")) * 2.0
    score += bool_value(row.get("cvm_like") or row.get("is_like")) * 1.25
    score += bool_value(row.get("comment") or row.get("is_comment")) * 0.8
    score += bool_value(row.get("follow") or row.get("is_follow")) * 0.7
    score += bool_value(row.get("collect")) * 0.65
    score += bool_value(row.get("forward") or row.get("is_forward")) * 0.45
    score -= bool_value(row.get("hate") or row.get("is_hate")) * 1.5
    score += stable_float(f"{seed}:{row.get('_demo_index', '')}", 0.0, 0.25)
    return max(0.01, score)


def candidate_video_id(item: Any) -> str:
    if isinstance(item, str):
        return item
    if not isinstance(item, dict):
        return ""
    return str(item.get("videoId") or item.get("video_id") or item.get("pid") or "").strip()


def choose_demo_row(seed: str, rows: list[dict[str, str]]) -> dict[str, str] | None:
    if not rows:
        return None
    return rows[stable_int(seed, len(rows))]


def stage_multiplier(stage: str) -> float:
    if "kuairand" in stage.lower():
        return 1.04
    if "mmoe" in stage.lower():
        return 1.0
    return 0.98


def bool_value(value: Any) -> bool:
    text = str(value).strip().lower()
    return text in {"1", "true", "t", "yes", "y"}


def number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def stable_int(seed: str, modulo: int) -> int:
    if modulo <= 0:
        return 0
    raw = hashlib.md5(seed.encode("utf-8")).hexdigest()[:8]
    return int(raw, 16) % modulo


def stable_float(seed: str, low: float, high: float) -> float:
    raw = hashlib.md5(seed.encode("utf-8")).hexdigest()[:8]
    ratio = int(raw, 16) / 0xFFFFFFFF
    return low + (high - low) * ratio


def _read_rows(path: Path, limit: int) -> list[dict[str, str]]:
    for encoding in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            with path.open("r", encoding=encoding, newline="") as handle:
                reader = csv.DictReader(handle)
                rows = []
                for index, row in enumerate(reader):
                    clean = {str(key): "" if value is None else str(value) for key, value in row.items() if key is not None}
                    clean["_demo_index"] = str(index)
                    rows.append(clean)
                    if limit > 0 and len(rows) >= limit:
                        break
                return rows
        except UnicodeDecodeError:
            continue
    return []
