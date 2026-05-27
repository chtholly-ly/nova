# promote_model.py
# -*- coding: utf-8 -*-

"""
候选模型发布脚本

功能：
将微调生成的 complete_mmoe_model_finetuned.pth
替换为当前线上使用的 complete_mmoe_model.pth。

使用前提：
1. 微调模型已经生成
2. 验证指标通过要求
3. 人工或自动判断允许发布

使用示例：
python promote_model.py --model_dir models/current
"""

import os
import shutil
import argparse
from datetime import datetime


def promote_finetuned_model(model_dir="models/current"):
    current_model = os.path.join(model_dir, "complete_mmoe_model.pth")
    candidate_model = os.path.join(model_dir, "complete_mmoe_model_finetuned.pth")

    if not os.path.exists(candidate_model):
        raise FileNotFoundError(f"未找到候选微调模型: {candidate_model}")

    if os.path.exists(current_model):
        backup_name = f"complete_mmoe_model_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.pth"
        backup_path = os.path.join(model_dir, backup_name)
        shutil.copy2(current_model, backup_path)
        print(f"✓ 已备份当前模型: {backup_path}")

    shutil.copy2(candidate_model, current_model)
    print(f"✓ 已发布微调模型为当前模型: {current_model}")


def parse_args():
    parser = argparse.ArgumentParser(description="发布微调后的候选模型")
    parser.add_argument(
        "--model_dir",
        type=str,
        default="models/current",
        help="模型产物目录"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    promote_finetuned_model(model_dir=args.model_dir)