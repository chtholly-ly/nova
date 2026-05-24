"""
MMoE vs Shared-Bottom 对比训练脚本

使用方法：
---------
1. 训练 MMoE 模型：
   python train_mmoe.py --model mmoe

2. 训练 Shared-Bottom 模型（基线）：
   python train_mmoe.py --model shared_bottom

3. 对比两种模型：
   分别运行后查看训练日志和 AUC 指标
"""

import torch
import argparse
import matplotlib.pyplot as plt
import seaborn as sns
from sklearn.metrics import roc_curve, auc, confusion_matrix
import numpy as np
from config import *
from dataset_module import create_dataloaders
from data_preprocessing import prepare_dataset
from trainer import Trainer


def train_model(model_type='mmoe'):
    """
    训练指定类型的模型
    
    Args:
        model_type: 'mmoe' 或 'shared_bottom'
    """
    print("\n" + "=" * 70)
    print(f"训练 {model_type.upper()} 模型")
    print("=" * 70)
    
    # 1. 加载和预处理数据
    print("\nStep 1: 加载数据...")
    df, _, _ = prepare_dataset()
    
    # 2. 创建数据加载器
    print("\nStep 2: 创建DataLoader...")
    train_loader, val_loader, test_loader, label_encoders, scaler = create_dataloaders(df)
    
    # 计算类别特征的基数（cardinalities）
    cardinalities = []
    for col in CATEGORICAL_FEATURES:
        le = label_encoders[col]
        cardinalities.append(len(le.classes_))
    
    print(f"  类别特征基数: {cardinalities}")
    print(f"  训练集批次: {len(train_loader)}")
    print(f"  验证集批次: {len(val_loader)}")
    print(f"  测试集批次: {len(test_loader)}")
    
    # 3. 创建模型
    print(f"\nStep 3: 创建 {model_type.upper()} 模型...")
    
    if model_type == 'mmoe':
        from models.mmoe_model import MMoEVideoNet
        
        model = MMoEVideoNet(
            num_numerical=len(NUMERICAL_FEATURES),
            num_categorical=len(CATEGORICAL_FEATURES),
            cardinalities=cardinalities,
            embed_dim=EMBEDDING_DIM,
            num_experts=4,  # 4个专家网络
            expert_output_dim=32  # 降低维度以抑制过拟合（从64降到32）
        )
        
        print(f"  ✓ MMoE 架构")
        print(f"  - 专家数量: 4")
        print(f"  - 专家输出维度: 64")
        print(f"  - 门控网络: 任务特定（点击/点赞）")
        
    elif model_type == 'shared_bottom':
        from models.multitask_model import MultiTaskVideoNet
        
        model = MultiTaskVideoNet(
            num_numerical=len(NUMERICAL_FEATURES),
            num_categorical=len(CATEGORICAL_FEATURES),
            cardinalities=cardinalities,
            embed_dim=EMBEDDING_DIM
        )
        
        print(f"  ✓ Shared-Bottom 架构")
        print(f"  - 共享底层 MLP")
        print(f"  - Dropout: 0.5 (已增强)")
        
    else:
        raise ValueError(f"未知的模型类型: {model_type}")
    
    # 计算参数量
    total_params = sum(p.numel() for p in model.parameters())
    print(f"  - 总参数量: {total_params:,}")
    
    # 4. 创建训练器
    print(f"\nStep 4: 初始化训练器...")
    device = torch.device(DEVICE)
    trainer = Trainer(model, train_loader, val_loader, test_loader, device)
    
    # 5. 开始训练
    print(f"\nStep 5: 开始训练...")
    history = trainer.train()
    
    # 6. 在测试集上评估
    print(f"\nStep 6: 测试集评估...")
    test_metrics = trainer.evaluate(test_loader, name="Test")
    
    print(f"\n{'=' * 70}")
    print(f"📊 {model_type.upper()} 模型测试结果")
    print(f"{'=' * 70}")
    print(f"  Click AUC:  {test_metrics['click_auc']:.4f}")
    print(f"  Like AUC:   {test_metrics['like_auc']:.4f}")
    print(f"  Click Acc:  {test_metrics['click_acc']:.4f}")
    print(f"  Test Loss:  {test_metrics['loss']:.4f}")
    print(f"{'=' * 70}")
    
    # 7. 保存训练历史图
    save_path = f'training_history_{model_type}.png'
    trainer.plot_training_history(save_path=save_path)
    
    # 8. 保存模型
    model_save_path = f'models/{model_type}_model.pth'
    torch.save(model.state_dict(), model_save_path)
    print(f"\n💾 模型已保存到: {model_save_path}")
    
    # 9. 绘制高级统计图
    plot_advanced_metrics(trainer, test_loader, model_type)
    
    return history, test_metrics


def plot_advanced_metrics(trainer, test_loader, model_type):
    """
    分别绘制 ROC 曲线和混淆矩阵等高级统计图
    """
    print("\n📊 正在生成高级统计图...")
    trainer.model.eval()
    
    all_click_preds, all_click_targets = [], []
    all_like_preds, all_like_targets = [], []
    
    with torch.no_grad():
        for batch in test_loader:
            numerical = batch['numerical'].to(trainer.device)
            categorical = batch['categorical'].to(trainer.device)
            click_preds, like_preds = trainer.model(numerical, categorical)
            
            all_click_preds.extend(click_preds.cpu().numpy())
            all_click_targets.extend(batch['click_target'].numpy())
            all_like_preds.extend(like_preds.cpu().numpy())
            all_like_targets.extend(batch['like_target'].numpy())
    
    all_click_preds = np.array(all_click_preds)
    all_click_targets = np.array(all_click_targets)
    all_like_preds = np.array(all_like_preds)
    all_like_targets = np.array(all_like_targets)
    
    # 1. Click ROC Curve
    fpr_c, tpr_c, _ = roc_curve(all_click_targets, all_click_preds)
    auc_c = auc(fpr_c, tpr_c)
    plt.figure(figsize=(8, 6))
    plt.plot(fpr_c, tpr_c, label=f'Click AUC = {auc_c:.4f}')
    plt.plot([0, 1], [0, 1], 'k--')
    plt.title(f'{model_type.upper()} - Click ROC Curve')
    plt.xlabel('False Positive Rate')
    plt.ylabel('True Positive Rate')
    plt.legend()
    plt.grid(True)
    path_click_roc = f'roc_curve_click_{model_type}.png'
    plt.savefig(path_click_roc, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  ✓ Click ROC 曲线已保存: {path_click_roc}")
    
    # 2. Like ROC Curve
    fpr_l, tpr_l, _ = roc_curve(all_like_targets, all_like_preds)
    auc_l = auc(fpr_l, tpr_l)
    plt.figure(figsize=(8, 6))
    plt.plot(fpr_l, tpr_l, label=f'Like AUC = {auc_l:.4f}', color='orange')
    plt.plot([0, 1], [0, 1], 'k--')
    plt.title(f'{model_type.upper()} - Like ROC Curve')
    plt.xlabel('False Positive Rate')
    plt.ylabel('True Positive Rate')
    plt.legend()
    plt.grid(True)
    path_like_roc = f'roc_curve_like_{model_type}.png'
    plt.savefig(path_like_roc, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  ✓ Like ROC 曲线已保存: {path_like_roc}")
    
    # 3. Click Confusion Matrix
    cm_click = confusion_matrix(all_click_targets, (all_click_preds >= 0.5).astype(int))
    plt.figure(figsize=(6, 5))
    sns.heatmap(cm_click, annot=True, fmt='d', cmap='Blues')
    plt.title('Click Task Confusion Matrix')
    plt.ylabel('Actual')
    plt.xlabel('Predicted')
    path_click_cm = f'confusion_matrix_click_{model_type}.png'
    plt.savefig(path_click_cm, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  ✓ Click 混淆矩阵已保存: {path_click_cm}")
    
    # 4. Like Confusion Matrix
    cm_like = confusion_matrix(all_like_targets, (all_like_preds >= 0.5).astype(int))
    plt.figure(figsize=(6, 5))
    sns.heatmap(cm_like, annot=True, fmt='d', cmap='Oranges')
    plt.title('Like Task Confusion Matrix')
    plt.ylabel('Actual')
    plt.xlabel('Predicted')
    path_like_cm = f'confusion_matrix_like_{model_type}.png'
    plt.savefig(path_like_cm, dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  ✓ Like 混淆矩阵已保存: {path_like_cm}")


def compare_models():
    """
    对比两种模型的性能
    """
    print("\n" + "=" * 70)
    print("模型对比实验")
    print("=" * 70)
    
    results = {}
    
    # 训练 Shared-Bottom
    print("\n" + "=" * 70)
    print("实验 1: Shared-Bottom 基线模型")
    print("=" * 70)
    sb_history, sb_metrics = train_model('shared_bottom')
    results['shared_bottom'] = sb_metrics
    
    # 训练 MMoE
    print("\n" + "=" * 70)
    print("实验 2: MMoE 模型")
    print("=" * 70)
    mmoe_history, mmoe_metrics = train_model('mmoe')
    results['mmoe'] = mmoe_metrics
    
    # 打印对比结果
    print("\n" + "=" * 70)
    print("📊 模型对比结果")
    print("=" * 70)
    print(f"{'指标':<15} {'Shared-Bottom':<20} {'MMoE':<20} {'提升':<10}")
    print("-" * 70)
    
    for metric in ['click_auc', 'like_auc', 'click_acc']:
        sb_val = results['shared_bottom'][metric]
        mmoe_val = results['mmoe'][metric]
        improvement = ((mmoe_val - sb_val) / sb_val) * 100
        
        print(f"{metric:<15} {sb_val:<20.4f} {mmoe_val:<20.4f} {improvement:+.2f}%")
    
    print("=" * 70)
    
    # 分析结论
    print("\n💡 分析结论:")
    click_improvement = ((results['mmoe']['click_auc'] - results['shared_bottom']['click_auc']) 
                         / results['shared_bottom']['click_auc']) * 100
    like_improvement = ((results['mmoe']['like_auc'] - results['shared_bottom']['like_auc']) 
                        / results['shared_bottom']['like_auc']) * 100
    
    if click_improvement > 0.5 or like_improvement > 0.5:
        print("  ✓ MMoE 显著提升了至少一个任务的 AUC (>0.5%)")
        print("  ✓ 说明任务间存在冲突，MMoE 的门控机制有效缓解了这个问题")
    else:
        print("  - MMoE 提升不明显，可能原因:")
        print("    1. 任务间冲突不严重")
        print("    2. 需要调整专家数量或超参数")
        print("    3. 数据量不足，需要更多训练")
    
    print("=" * 70)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='MMoE vs Shared-Bottom 对比训练')
    parser.add_argument('--model', type=str, default='mmoe',
                       choices=['mmoe', 'shared_bottom', 'compare'],
                       help='选择要训练的模型类型')
    
    args = parser.parse_args()
    
    if args.model == 'compare':
        compare_models()
    else:
        train_model(args.model)
