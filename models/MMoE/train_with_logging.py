"""
带日志保存功能的训练脚本
将所有训练日志保存到文件，方便后续查看和分析
"""

import torch
import sys
import os
import logging
from datetime import datetime

# 导入自定义模块
from config import *
from data_preprocessing import prepare_dataset
from dataset_module import create_dataloaders
from models.multitask_model import MultiTaskVideoNet
from trainer import Trainer


def setup_logger(log_dir='logs'):
    """
    设置日志记录器
    
    Args:
        log_dir: 日志文件目录
    
    Returns:
        logger: 配置好的logger对象
        log_file: 日志文件路径
    """
    # 创建日志目录
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)
    
    # 生成日志文件名（包含时间戳）
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_file = os.path.join(log_dir, f'train_{timestamp}.log')
    
    # 创建logger
    logger = logging.getLogger('TrainingLogger')
    logger.setLevel(logging.DEBUG)
    
    # 清除已有的handlers（避免重复）
    logger.handlers.clear()
    
    # 创建文件handler
    file_handler = logging.FileHandler(log_file, encoding='utf-8')
    file_handler.setLevel(logging.DEBUG)
    
    # 创建控制台handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    
    # 设置格式
    formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)
    
    # 添加handlers
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    
    return logger, log_file


def main():
    """
    主函数 - 完整的训练流程（带日志保存）
    """
    # 设置日志
    logger, log_file = setup_logger()
    
    logger.info("=" * 70)
    logger.info("🎯 短视频多任务推荐系统 (点击 + 点赞)")
    logger.info("=" * 70)
    logger.info(f"日志文件: {log_file}")
    logger.info("")
    
    try:
        # Step 1-4: 数据预处理
        logger.info("📊 Phase 1: 数据预处理")
        df, label_encoders, scaler = prepare_dataset()
        
        # 记录数据统计
        logger.info(f"数据集大小: {len(df):,} 条")
        logger.info(f"点击正样本: {(df[CLICK_TARGET]==1).sum():,} ({(df[CLICK_TARGET]==1).mean()*100:.2f}%)")
        logger.info(f"点赞正样本: {(df[LIKE_TARGET]==1).sum():,} ({(df[LIKE_TARGET]==1).mean()*100:.2f}%)")
        logger.info("")
        
        # Step 5: 创建DataLoader
        logger.info("📊 Phase 2: 创建DataLoader")
        train_loader, val_loader, test_loader, label_encoders, scaler = create_dataloaders(df)
        logger.info("")
        
        # Step 6: 创建多任务模型
        logger.info("📊 Phase 3: 创建多任务模型")
        
        # 计算每个类别特征的cardinality
        cardinalities = []
        for col in CATEGORICAL_FEATURES:
            cardinality = df[col].nunique()
            cardinalities.append(cardinality)
        
        logger.info(f"数值特征数量: {len(NUMERICAL_FEATURES)}")
        logger.info(f"类别特征数量: {len(CATEGORICAL_FEATURES)}")
        logger.info(f"类别特征 cardinalities: {cardinalities}")
        
        model = MultiTaskVideoNet(
            num_numerical=len(NUMERICAL_FEATURES),
            num_categorical=len(CATEGORICAL_FEATURES),
            cardinalities=cardinalities,
            embed_dim=EMBEDDING_DIM
        )
        
        logger.info(f"\n模型结构:")
        logger.info(str(model))
        
        # 计算参数量
        total_params = sum(p.numel() for p in model.parameters())
        trainable_params = sum(p.numel() for p in model.parameters() if p.requires_grad)
        logger.info(f"\n总参数量: {total_params:,}")
        logger.info(f"可训练参数量: {trainable_params:,}")
        logger.info("")
        
        # Step 7: 训练
        logger.info("📊 Phase 4: 训练模型")
        logger.info(f"设备: {DEVICE}")
        logger.info(f"训练轮数: {EPOCHS}")
        logger.info(f"学习率: {LEARNING_RATE}")
        logger.info(f"Batch size: {BATCH_SIZE}")
        logger.info(f"点击损失权重: {CLICK_LOSS_WEIGHT}")
        logger.info(f"点赞损失权重: {LIKE_LOSS_WEIGHT}")
        logger.info("")
        
        trainer = Trainer(model, train_loader, val_loader, test_loader, device=DEVICE)
        history = trainer.train()
        
        # 记录训练历史摘要
        logger.info("\n" + "=" * 70)
        logger.info("📈 训练历史摘要")
        logger.info("=" * 70)
        logger.info(f"最终训练Total Loss: {history['train_total_loss'][-1]:.4f}")
        logger.info(f"最终验证Total Loss: {history['val_total_loss'][-1]:.4f}")
        logger.info(f"最佳验证点击AUC: {max(history['val_click_auc']):.4f}")
        logger.info(f"最佳验证点赞AUC: {max(history['val_like_auc']):.4f}")
        logger.info("")
        
        # Step 8: 测试集评估
        logger.info("📊 Phase 5: 测试集最终评估")
        test_metrics = trainer.evaluate(test_loader, name="Test Set")
        
        logger.info("\n" + "=" * 70)
        logger.info("📈 测试集最终结果")
        logger.info("=" * 70)
        logger.info(f"  Total Loss:   {test_metrics['loss']:.4f}")
        logger.info(f"  Click AUC:    {test_metrics.get('click_auc', 0):.4f}")
        logger.info(f"  Like AUC:     {test_metrics.get('like_auc', 0):.4f}")
        logger.info(f"  Click Acc:    {test_metrics.get('click_acc', 0):.4f}")
        logger.info("=" * 70)
        logger.info("")
        
        # Step 9: 绘制训练曲线
        logger.info("📊 Phase 6: 可视化")
        trainer.plot_training_history(save_path='training_history.png')
        logger.info("")
        
        # Step 10: 保存模型
        logger.info("📊 Phase 7: 保存模型")
        model_save_path = 'multitask_model.pth'
        torch.save({
            'model_state_dict': model.state_dict(),
            'label_encoders': label_encoders,
            'scaler': scaler,
            'config': {
                'numerical_features': NUMERICAL_FEATURES,
                'categorical_features': CATEGORICAL_FEATURES,
                'cardinalities': cardinalities,
                'test_metrics': test_metrics
            }
        }, model_save_path)
        logger.info(f"✅ 模型已保存到: {model_save_path}")
        logger.info("")
        
        # 总结
        logger.info("\n" + "✨" * 30)
        logger.info("训练完成总结")
        logger.info("✨" * 30)
        logger.info(f"✓ 数据处理完成")
        logger.info(f"✓ 多任务模型训练完成")
        logger.info(f"✓ 最佳验证点击AUC: {max(history['val_click_auc']):.4f}")
        logger.info(f"✓ 最佳验证点赞AUC: {max(history['val_like_auc']):.4f}")
        logger.info(f"✓ 模型已保存")
        logger.info(f"✓ 日志已保存到: {log_file}")
        logger.info("\n下一步建议:")
        logger.info("  1. 检查Loss是否正常下降")
        logger.info("  2. 对比点击和点赞任务的AUC")
        logger.info("  3. 调整任务权重优化性能")
        logger.info("  4. 尝试更复杂的架构 (MMoE, PLE等)")
        logger.info("✨" * 30 + "\n")
        
        return model, test_metrics
        
    except Exception as e:
        logger.error(f"\n❌ 训练过程中出现错误: {e}")
        import traceback
        logger.error(traceback.format_exc())
        raise


if __name__ == "__main__":
    try:
        model, metrics = main()
    except Exception as e:
        print(f"\n❌ 训练失败，请查看日志文件获取详细信息")
        sys.exit(1)
