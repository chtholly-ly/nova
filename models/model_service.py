#!/usr/bin/env python
"""Lightweight local model-serving API for nova recommendation ranking.

Endpoints:
  POST /rank/mmoe
  POST /rank/kuairand
  POST /rank/pipeline
  POST /predict/mmoe

The service is deliberately dependency-light so the Java backend can call it in
development. In demo mode it ranks backend candidates with deterministic scores
derived from a fixed 100-row sample of the bundled MMoE training data. KuaiRand
keeps its stage in the pipeline but is simulated because its usable processed
online dataset is not present.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from demo_mmoe_data import demo_source_path, load_demo_rows, rank_with_demo_rows
from real_mmoe_finetune import predict_mmoe_rows


ROOT = Path(__file__).resolve().parent
KUAI_DIR = ROOT / "KuaiRand-27K"
MMOE_MODEL = ROOT / "MMoE" / "models" / "complete_mmoe_model.pth"
MMOE_CURRENT_MODEL = ROOT / "MMoE" / "models" / "current" / "complete_mmoe_model.pth"

# KuaiRand 的在线可用数据和 checkpoint 不完整，因此服务启动时只做懒加载尝试。
_kuairand_predictor = None
_kuairand_load_attempted = False


def stable_jitter(user_id: str, video_id: str, stage: str) -> float:
    """Generate deterministic jitter so demo ranking is stable but not tied."""
    raw = f"{stage}:{user_id}:{video_id}".encode("utf-8")
    value = int(hashlib.md5(raw).hexdigest()[:8], 16)
    return (value % 10000) / 100000.0


def number(value: Any, default: float = 0.0) -> float:
    """Safely convert request values to float for heuristic fallback scoring."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def heuristic_rank(stage: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Fallback ranker used when demo rows cannot produce scores."""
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
    """Try to load KuaiRand predictor only once; keep service usable if missing."""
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
    # KuaiRand is kept as the fine-rank stage for architecture demonstration.
    # Its dataset/artifacts are incomplete in this workspace, so use the same
    # MMoE demo rows and mark the source as simulated.
    return rank_with_demo_rows("kuairand-simulated", payload) or heuristic_rank("kuairand-simulated", payload)


def mmoe_rank(payload: dict[str, Any]) -> list[dict[str, Any]]:
    # MMoE owns the demo dataset. Scores are not computed from nova's system
    # behavior features; each backend candidate is assigned a deterministic row
    # from the fixed 100-row MMoE sample.
    return rank_with_demo_rows("mmoe-demo", payload) or heuristic_rank("mmoe-demo-fallback", payload)


def pipeline_rank(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Backend recommendation pipeline: MMoE coarse rank, KuaiRand fine rank."""
    coarse_payload = dict(payload)
    coarse_payload["topN"] = int(payload.get("coarseTopN") or 50)
    coarse = mmoe_rank(coarse_payload)

    fine_payload = dict(payload)
    fine_payload["topN"] = int(payload.get("topN") or 20)
    fine_payload["candidates"] = coarse
    return kuairand_rank(fine_payload)


def mmoe_predict(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Realtime inference entry used by Flink.

    Flink has already joined request candidates with feature rows, so Python only
    validates the samples and calls predict_mmoe_rows for MMoE forward inference.
    """
    samples = payload.get("samples") or []
    if not isinstance(samples, list):
        raise ValueError("samples must be a list")
    rows = [item for item in samples if isinstance(item, dict)]
    return predict_mmoe_rows(rows)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        # Health endpoint is useful before submitting the Flink realtime predict job.
        if self.path == "/health":
            self.write_json({
                "ok": True,
                "mode": "mmoe-demo-sample",
                "mmoeModelExists": MMOE_MODEL.exists(),
                "mmoeCurrentModelExists": MMOE_CURRENT_MODEL.exists(),
                "mmoeDemoRows": len(load_demo_rows()),
                "mmoeDemoSource": demo_source_path(),
                "kuairandLoaded": False,
                "kuairandMode": "simulated",
            })
            return
        self.write_json({"error": "not found"}, status=404)

    def do_POST(self):
        try:
            payload = self.read_json()
            # /rank/* is used by the backend recommendation page.
            if self.path == "/rank/mmoe":
                items = mmoe_rank(payload)
                stage = "mmoe"
            elif self.path == "/rank/kuairand":
                items = kuairand_rank(payload)
                stage = "kuairand"
            elif self.path == "/rank/pipeline":
                items = pipeline_rank(payload)
                stage = "pipeline"
            elif self.path == "/predict/mmoe":
                # /predict/mmoe is used by the Flink realtime inference job.
                items = mmoe_predict(payload)
                self.write_json({"stage": "mmoe_predict", "model": "mmoe", "items": items})
                return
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

    # ThreadingHTTPServer keeps multiple Flink requests from blocking each other.
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"nova model service listening on http://{args.host}:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
