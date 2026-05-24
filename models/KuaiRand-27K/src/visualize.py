"""Visualization for training curves, ROC, and prediction analysis."""
import os
import numpy as np
import matplotlib.pyplot as plt
from sklearn.metrics import roc_curve, auc


def setup_style():
    """Configure matplotlib for consistent, clean charts."""
    plt.style.use("seaborn-v0_8-whitegrid")
    plt.rcParams.update({
        "figure.dpi": 150,
        "savefig.dpi": 150,
        "savefig.bbox": "tight",
        "font.size": 11,
    })


def plot_training_curves(history, save_dir="checkpoints", task_names=None):
    """Plot training loss, validation loss, and per-task validation AUC."""
    setup_style()
    epochs = range(1, len(history["train_loss"]) + 1)

    if task_names is None:
        # Detect from history keys
        task_names = [k.replace("val_auc_", "") for k in history
                      if k.startswith("val_auc_") and len(k) > 8]

    n_tasks = len(task_names) if task_names else 1
    n_cols = 1 + max(n_tasks, 1)

    fig, axes = plt.subplots(1, n_cols, figsize=(6 * n_cols, 5))
    if n_cols == 1:
        axes = [axes]

    # Loss
    axes[0].plot(epochs, history["train_loss"], "b-o", markersize=4, label="Train Loss")
    axes[0].plot(epochs, history["val_loss"], "r-o", markersize=4, label="Val Loss")
    axes[0].set_xlabel("Epoch")
    axes[0].set_ylabel("BCE Loss")
    axes[0].set_title("Training & Validation Loss")
    axes[0].legend()
    axes[0].grid(True, alpha=0.3)

    # Per-task AUC
    colors = ["#2ecc71", "#e74c3c", "#3498db", "#9b59b6", "#f39c12"]
    for i, task in enumerate(task_names):
        ax = axes[i + 1] if i + 1 < len(axes) else axes[0]
        key = f"val_auc_{task}" if f"val_auc_{task}" in history else "val_auc"
        if key not in history:
            continue
        auc_vals = history[key]
        best_idx = np.argmax(auc_vals)
        best_val = auc_vals[best_idx]
        color = colors[i % len(colors)]
        ax.plot(epochs, auc_vals, "-o", color=color, markersize=4, label=task)
        ax.axhline(y=best_val, color=color, linestyle="--", alpha=0.4,
                    label=f"Best={best_val:.4f}")
        ax.set_xlabel("Epoch")
        ax.set_ylabel("AUC")
        ax.set_title(f"Val AUC - {task}")
        ax.legend(fontsize=9)
        ax.grid(True, alpha=0.3)

    plt.tight_layout()
    path = os.path.join(save_dir, "training_curves.png")
    plt.savefig(path)
    plt.close()
    print(f"Training curves saved to {path}")


def plot_roc_curve(labels, preds, save_path="checkpoints/roc_curve.png"):
    """Plot ROC curve for binary classification."""
    setup_style()
    fpr, tpr, _ = roc_curve(labels, preds)
    roc_auc = auc(fpr, tpr)

    fig, ax = plt.subplots(figsize=(7, 6))
    ax.plot(fpr, tpr, "b-", linewidth=2, label=f"ROC (AUC = {roc_auc:.4f})")
    ax.plot([0, 1], [0, 1], "k--", linewidth=1, alpha=0.5, label="Random")
    ax.set_xlabel("False Positive Rate")
    ax.set_ylabel("True Positive Rate")
    ax.set_title("ROC Curve")
    ax.legend(loc="lower right")
    ax.grid(True, alpha=0.3)

    plt.tight_layout()
    plt.savefig(save_path)
    plt.close()
    print(f"ROC curve saved to {save_path}")
    return roc_auc


def plot_pred_distribution(labels, preds, save_path="checkpoints/pred_distribution.png"):
    """Plot histogram of predicted probabilities split by actual label."""
    setup_style()
    labels = np.array(labels)
    preds = np.array(preds)

    pos_preds = preds[labels == 1]
    neg_preds = preds[labels == 0]

    fig, ax = plt.subplots(figsize=(10, 5))
    bins = np.linspace(0, 1, 51)
    ax.hist(neg_preds, bins=bins, alpha=0.6, color="blue", label=f"Negative (n={len(neg_preds)})",
            edgecolor="white", linewidth=0.5)
    ax.hist(pos_preds, bins=bins, alpha=0.6, color="red", label=f"Positive (n={len(pos_preds)})",
            edgecolor="white", linewidth=0.5)
    ax.set_xlabel("Predicted Probability")
    ax.set_ylabel("Count")
    ax.set_title("Prediction Distribution by Actual Label")
    ax.legend()
    ax.grid(True, alpha=0.3, axis="y")

    plt.tight_layout()
    plt.savefig(save_path)
    plt.close()
    print(f"Prediction distribution saved to {save_path}")


def plot_evaluation_summary(labels, preds, save_dir="checkpoints"):
    """Generate all evaluation plots."""
    os.makedirs(save_dir, exist_ok=True)
    roc_auc = plot_roc_curve(labels, preds, os.path.join(save_dir, "roc_curve.png"))
    plot_pred_distribution(labels, preds, os.path.join(save_dir, "pred_distribution.png"))
    return roc_auc
