#!/usr/bin/env python
"""Lightweight local model-serving API for nova recommendation ranking.

Endpoints:
  POST /rank/mmoe
  POST /rank/kuairand
  POST /rank/pipeline

The service is deliberately dependency-light so the Java backend can call it in
development. It will use the KuaiRand predictor if its processed artifacts are
present; otherwise it returns deterministic ranking scores from the recall score.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
KUAI_DIR = ROOT / "KuaiRand-27K"
MMOE_MODEL = ROOT / "MMoE" / "models" / "complete_mmoe_model.pth"

_kuairand_predictor = None
_kuairand_load_attempted = False


def stable_jitter(user_id: str, video_id: str, stage: str) -> float:
    raw = f"{stage}:{user_id}:{video_id}".encode("utf-8")
    value = int(hashlib.md5(raw).hexdigest()[:8], 16)
    return (value % 10000) / 100000.0


def number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def heuristic_rank(stage: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    user_id = str(payload.get("userId") or payload.get("user_id") or "")
    top_n = int(payload.get("topN") or payload.get("top_k") or 20)
    candidates = payload.get("candidates") or []
    stage_weight = 1.0 if stage == "mmoe" else 1.05

    ranked = []
    for index, item in enumerate(candidates):
        if isinstance(item, str):
            video_id = item
            base_score = len(candidates) - index
            source = "candidate"
        else:
            video_id = str(item.get("videoId") or item.get("video_id") or item.get("pid") or "")
            base_score = number(item.get("score"), len(candidates) - index)
            source = str(item.get("source") or "candidate")
        if not video_id:
            continue
        score = base_score * stage_weight + stable_jitter(user_id, video_id, stage)
        ranked.append({"videoId": video_id, "score": score, "source": f"{stage}:{source}"})

    ranked.sort(key=lambda row: row["score"], reverse=True)
    return ranked[:top_n]


def load_kuairand_predictor():
    global _kuairand_predictor, _kuairand_load_attempted
    if _kuairand_load_attempted:
        return _kuairand_predictor
    _kuairand_load_attempted = True

    processed_dir = KUAI_DIR / "data" / "processed"
    checkpoint_dir = KUAI_DIR / "checkpoints"
    if not (processed_dir / "feature_info.pkl").exists() or not (processed_dir / "encoders.pkl").exists():
        return None

    try:
        sys.path.insert(0, str(KUAI_DIR))
        from predict import Predictor  # type: ignore

        _kuairand_predictor = Predictor(
            checkpoint_dir=str(checkpoint_dir),
            processed_dir=str(processed_dir),
            device="cpu",
        )
    except Exception:
        _kuairand_predictor = None
    return _kuairand_predictor


def kuairand_rank(payload: dict[str, Any]) -> list[dict[str, Any]]:
    predictor = load_kuairand_predictor()
    if predictor is None:
        return heuristic_rank("kuairand", payload)

    user_id = str(payload.get("userId") or payload.get("user_id") or "")
    top_n = int(payload.get("topN") or payload.get("top_k") or 20)
    candidates = payload.get("candidates") or []
    candidate_ids = [
        str(item if isinstance(item, str) else item.get("videoId") or item.get("video_id") or item.get("pid") or "")
        for item in candidates
    ]
    candidate_ids = [video_id for video_id in candidate_ids if video_id]

    try:
        ranked = predictor.recommend(user_id, candidate_ids, top_k=top_n, score_task="click")
    except Exception:
        ranked = []
    if not ranked:
        return heuristic_rank("kuairand", payload)
    return [
        {"videoId": str(video_id), "score": float(score), "source": "kuairand"}
        for video_id, score in ranked[:top_n]
    ]


def mmoe_rank(payload: dict[str, Any]) -> list[dict[str, Any]]:
    # The current MMoE artifact is a state_dict without the fitted encoders/scaler
    # needed to safely reproduce online features. Keep the endpoint stable and use
    # recall-score based ranking until a full inference checkpoint is exported.
    return heuristic_rank("mmoe" if MMOE_MODEL.exists() else "mmoe-fallback", payload)


def pipeline_rank(payload: dict[str, Any]) -> list[dict[str, Any]]:
    coarse_payload = dict(payload)
    coarse_payload["topN"] = int(payload.get("coarseTopN") or 50)
    coarse = mmoe_rank(coarse_payload)

    fine_payload = dict(payload)
    fine_payload["topN"] = int(payload.get("topN") or 20)
    fine_payload["candidates"] = coarse
    return kuairand_rank(fine_payload)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.write_json({"ok": True, "kuairandLoaded": load_kuairand_predictor() is not None})
            return
        self.write_json({"error": "not found"}, status=404)

    def do_POST(self):
        try:
            payload = self.read_json()
            if self.path == "/rank/mmoe":
                items = mmoe_rank(payload)
                stage = "mmoe"
            elif self.path == "/rank/kuairand":
                items = kuairand_rank(payload)
                stage = "kuairand"
            elif self.path == "/rank/pipeline":
                items = pipeline_rank(payload)
                stage = "pipeline"
            else:
                self.write_json({"error": "not found"}, status=404)
                return
            self.write_json({"stage": stage, "items": items})
        except Exception as exc:
            self.write_json({"error": str(exc)}, status=500)

    def read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length).decode("utf-8") if length else "{}"
        return json.loads(body or "{}")

    def write_json(self, value: dict[str, Any], status: int = 200):
        body = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):  # noqa: A002
        return


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18080)
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"nova model service listening on http://{args.host}:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
