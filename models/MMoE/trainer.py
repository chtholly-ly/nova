"""
训练和评估模块
- 训练循环
- 验证循环
- 损失函数和评估指标
- 可视化训练过程
"""

import torch
import torch.nn as nn
from torch.optim import Adam
import numpy as np
from tqdm import tqdm
import matplotlib.pyplot as plt
from sklearn.metrics import roc_auc_score, log_loss, accuracy_score
from config import *
from models.multitask_model import compute_multitask_loss


class Trainer:
    """
    推荐系统模型训练器
    """
    def __init__(self, model, train_loader, val_loader, test_loader, device=None):
        """
        Args:
            model: PyTorch模型
            train_loader: 训练集DataLoader
            val_loader: 验证集DataLoader
            test_loader: 测试集DataLoader
            device: 计算设备
        """
        self.model = model
        self.train_loader = train_loader
        self.val_loader = val_loader
        self.test_loader = test_loader
        self.device = device or torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        
        # 将模型移到设备上
        self.model.to(self.device)
        
        # 损失函数和优化器
        # 注意：多任务模型的损失计算在 compute_multitask_loss 中完成
        self.optimizer = Adam(model.parameters(), lr=LEARNING_RATE, weight_decay=WEIGHT_DECAY)
        
        # 学习率调度器
        self.scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(
            self.optimizer, mode='min', factor=0.5, patience=3, verbose=True
        )
        
        # 记录训练历史
        self.history = {
            'train_total_loss': [],
            'train_click_loss': [],
            'train_like_loss': [],
            'val_total_loss': [],
            'val_click_loss': [],
            'val_like_loss': [],
            'val_click_auc': [],
            'val_like_auc': [],
            'train_click_acc': [],
            'val_click_acc': []
        }
    
    def train_epoch(self, epoch):
        """
        训练一个epoch
        
        Returns:
            avg_total_loss: 平均总损失
            avg_click_loss: 平均点击损失
            avg_like_loss: 平均点赞损失
            click_auc: 点击 AUC
            click_acc: 点击准确率
        """
        self.model.train()
        total_loss = 0
        total_click_loss = 0
        total_like_loss = 0
        all_click_preds = []
        all_click_targets = []
        
        progress_bar = tqdm(self.train_loader, desc=f'Epoch {epoch+1}/{EPOCHS} [Train]')
        
        for batch in progress_bar:
            # 获取数据
            numerical = batch['numerical'].to(self.device)
            categorical = batch['categorical'].to(self.device)
            click_targets = batch['click_target'].to(self.device)
            like_targets = batch['like_target'].to(self.device)
            
            # 前向传播
            click_preds, like_preds = self.model(numerical, categorical)
            
            # 计算多任务损失
            loss, click_loss, like_loss = compute_multitask_loss(
                click_preds, like_preds,
                click_targets, like_targets,
                click_weight=CLICK_LOSS_WEIGHT,
                like_weight=LIKE_LOSS_WEIGHT
            )
            
            # 反向传播
            self.optimizer.zero_grad()
            loss.backward()
            
            # 梯度裁剪（防止梯度爆炸）
            torch.nn.utils.clip_grad_norm_(self.model.parameters(), max_norm=1.0)
            
            self.optimizer.step()
            
            # 记录
            total_loss += loss.item()
            total_click_loss += click_loss.item()
            total_like_loss += like_loss.item()
            all_click_preds.extend(click_preds.detach().cpu().numpy())
            all_click_targets.extend(click_targets.cpu().numpy())
            
            # 更新进度条
            progress_bar.set_postfix({
                'total_loss': f'{loss.item():.4f}',
                'click_loss': f'{click_loss.item():.4f}',
                'like_loss': f'{like_loss.item():.4f}'
            })
        
        # 计算指标
        avg_total_loss = total_loss / len(self.train_loader)
        avg_click_loss = total_click_loss / len(self.train_loader)
        avg_like_loss = total_like_loss / len(self.train_loader)
        
        all_click_preds = np.array(all_click_preds)
        all_click_targets = np.array(all_click_targets)
        
        # AUC
        try:
            click_auc = roc_auc_score(all_click_targets, all_click_preds)
        except:
            click_auc = 0.5
        
        # 准确率
        preds_binary = (all_click_preds >= 0.5).astype(int)
        click_acc = accuracy_score(all_click_targets, preds_binary)
        
        return avg_total_loss, avg_click_loss, avg_like_loss, click_auc, click_acc
    
    @torch.no_grad()
    def validate(self, epoch):
        """
        验证
        
        Returns:
            avg_total_loss: 平均总损失
            avg_click_loss: 平均点击损失
            avg_like_loss: 平均点赞损失
            click_auc: 点击 AUC
            like_auc: 点赞 AUC
            click_acc: 点击准确率
        """
        self.model.eval()
        total_loss = 0
        total_click_loss = 0
        total_like_loss = 0
        all_click_preds = []
        all_click_targets = []
        all_like_preds = []
        all_like_targets = []
        
        progress_bar = tqdm(self.val_loader, desc=f'Epoch {epoch+1}/{EPOCHS} [Val]')
        
        for batch in progress_bar:
            numerical = batch['numerical'].to(self.device)
            categorical = batch['categorical'].to(self.device)
            click_targets = batch['click_target'].to(self.device)
            like_targets = batch['like_target'].to(self.device)
            
            click_preds, like_preds = self.model(numerical, categorical)
            loss, click_loss, like_loss = compute_multitask_loss(
                click_preds, like_preds,
                click_targets, like_targets,
                click_weight=CLICK_LOSS_WEIGHT,
                like_weight=LIKE_LOSS_WEIGHT
            )
            
            total_loss += loss.item()
            total_click_loss += click_loss.item()
            total_like_loss += like_loss.item()
            all_click_preds.extend(click_preds.cpu().numpy())
            all_click_targets.extend(click_targets.cpu().numpy())
            all_like_preds.extend(like_preds.cpu().numpy())
            all_like_targets.extend(like_targets.cpu().numpy())
            
            progress_bar.set_postfix({
                'total_loss': f'{loss.item():.4f}',
                'click_loss': f'{click_loss.item():.4f}'
            })
        
        avg_total_loss = total_loss / len(self.val_loader)
        avg_click_loss = total_click_loss / len(self.val_loader)
        avg_like_loss = total_like_loss / len(self.val_loader)
        
        all_click_preds = np.array(all_click_preds)
        all_click_targets = np.array(all_click_targets)
        all_like_preds = np.array(all_like_preds)
        all_like_targets = np.array(all_like_targets)
        
        try:
            click_auc = roc_auc_score(all_click_targets, all_click_preds)
        except:
            click_auc = 0.5
        
        try:
            like_auc = roc_auc_score(all_like_targets, all_like_preds)
        except:
            like_auc = 0.5
        
        preds_binary = (all_click_preds >= 0.5).astype(int)
        click_acc = accuracy_score(all_click_targets, preds_binary)
        
        return avg_total_loss, avg_click_loss, avg_like_loss, click_auc, like_auc, click_acc
    
    @torch.no_grad()
    def evaluate(self, loader, name="Test"):
        """
        在测试集上评估
        
        Returns:
            metrics: 评估指标字典
        """
        self.model.eval()
        total_loss = 0
        all_click_preds = []
        all_click_targets = []
        all_like_preds = []
        all_like_targets = []
        
        for batch in tqdm(loader, desc=f'Evaluating [{name}]'):
            numerical = batch['numerical'].to(self.device)
            categorical = batch['categorical'].to(self.device)
            click_targets = batch['click_target'].to(self.device)
            like_targets = batch['like_target'].to(self.device)
            
            click_preds, like_preds = self.model(numerical, categorical)
            loss, click_loss, like_loss = compute_multitask_loss(
                click_preds, like_preds,
                click_targets, like_targets,
                click_weight=CLICK_LOSS_WEIGHT,
                like_weight=LIKE_LOSS_WEIGHT
            )
            
            total_loss += loss.item()
            all_click_preds.extend(click_preds.cpu().numpy())
            all_click_targets.extend(click_targets.cpu().numpy())
            all_like_preds.extend(like_preds.cpu().numpy())
            all_like_targets.extend(like_targets.cpu().numpy())
        
        avg_loss = total_loss / len(loader)
        all_click_preds = np.array(all_click_preds)
        all_click_targets = np.array(all_click_targets)
        all_like_preds = np.array(all_like_preds)
        all_like_targets = np.array(all_like_targets)
        
        # 计算各种指标
        try:
            click_auc = roc_auc_score(all_click_targets, all_click_preds)
        except:
            click_auc = 0.5
        
        try:
            like_auc = roc_auc_score(all_like_targets, all_like_preds)
        except:
            like_auc = 0.5
        
        click_preds_binary = (all_click_preds >= 0.5).astype(int)
        click_acc = accuracy_score(all_click_targets, click_preds_binary)
        
        metrics = {
            'loss': avg_loss,
            'click_auc': click_auc,
            'like_auc': like_auc,
            'click_acc': click_acc
        }
        
        return metrics
    
    def train(self):
        """
        完整训练流程
        """
        print("\n" + "=" * 60)
        print("Step 7: 开始训练")
        print("=" * 60)
        print(f"设备: {self.device}")
        print(f"训练轮数: {EPOCHS}")
        print(f"学习率: {LEARNING_RATE}")
        print(f"Batch size: {BATCH_SIZE}")
        print(f"点击损失权重: {CLICK_LOSS_WEIGHT}")
        print(f"点赞损失权重: {LIKE_LOSS_WEIGHT}")
        print("=" * 60 + "\n")
        
        best_val_click_auc = 0
        best_model_state = None
        
        for epoch in range(EPOCHS):
            # 训练
            train_total_loss, train_click_loss, train_like_loss, \
            train_click_auc, train_click_acc = self.train_epoch(epoch)
            
            # 验证
            val_total_loss, val_click_loss, val_like_loss, \
            val_click_auc, val_like_auc, val_click_acc = self.validate(epoch)
            
            # 更新学习率
            self.scheduler.step(val_total_loss)
            
            # 记录历史
            self.history['train_total_loss'].append(train_total_loss)
            self.history['train_click_loss'].append(train_click_loss)
            self.history['train_like_loss'].append(train_like_loss)
            self.history['val_total_loss'].append(val_total_loss)
            self.history['val_click_loss'].append(val_click_loss)
            self.history['val_like_loss'].append(val_like_loss)
            self.history['val_click_auc'].append(val_click_auc)
            self.history['val_like_auc'].append(val_like_auc)
            self.history['train_click_acc'].append(train_click_acc)
            self.history['val_click_acc'].append(val_click_acc)
            
            # 打印结果
            print(f"\nEpoch {epoch+1}/{EPOCHS}:")
            print(f"  Train - Total Loss: {train_total_loss:.4f}, "
                  f"Click Loss: {train_click_loss:.4f}, "
                  f"Like Loss: {train_like_loss:.4f}")
            print(f"          Click AUC: {train_click_auc:.4f}, "
                  f"Click Acc: {train_click_acc:.4f}")
            print(f"  Val   - Total Loss: {val_total_loss:.4f}, "
                  f"Click Loss: {val_click_loss:.4f}, "
                  f"Like Loss: {val_like_loss:.4f}")
            print(f"          Click AUC: {val_click_auc:.4f}, "
                  f"Like AUC: {val_like_auc:.4f}, "
                  f"Click Acc: {val_click_acc:.4f}")
            
            # 保存最佳模型（基于点击AUC）
            if val_click_auc > best_val_click_auc:
                best_val_click_auc = val_click_auc
                best_model_state = self.model.state_dict().copy()
                print(f"  ✓ 新的最佳点击AUC: {best_val_click_auc:.4f}，已保存模型")
            
            print("-" * 60)
        
        # 加载最佳模型
        if best_model_state is not None:
            self.model.load_state_dict(best_model_state)
            print(f"\n✅ 训练完成！最佳验证点击AUC: {best_val_click_auc:.4f}")
        
        return self.history
    
    def plot_training_history(self, save_path='training_history.png'):
        """
        绘制训练历史曲线
        """
        fig, axes = plt.subplots(2, 3, figsize=(18, 10))
        
        epochs = range(1, len(self.history['train_total_loss']) + 1)
        
        # Total Loss曲线
        axes[0, 0].plot(epochs, self.history['train_total_loss'], 'b-', label='Train Total Loss')
        axes[0, 0].plot(epochs, self.history['val_total_loss'], 'r-', label='Val Total Loss')
        axes[0, 0].set_xlabel('Epoch')
        axes[0, 0].set_ylabel('Loss')
        axes[0, 0].set_title('Total Loss')
        axes[0, 0].legend()
        axes[0, 0].grid(True)
        
        # Click Loss曲线
        axes[0, 1].plot(epochs, self.history['train_click_loss'], 'b-', label='Train Click Loss')
        axes[0, 1].plot(epochs, self.history['val_click_loss'], 'r-', label='Val Click Loss')
        axes[0, 1].set_xlabel('Epoch')
        axes[0, 1].set_ylabel('Loss')
        axes[0, 1].set_title('Click Loss')
        axes[0, 1].legend()
        axes[0, 1].grid(True)
        
        # Like Loss曲线
        axes[0, 2].plot(epochs, self.history['train_like_loss'], 'b-', label='Train Like Loss')
        axes[0, 2].plot(epochs, self.history['val_like_loss'], 'r-', label='Val Like Loss')
        axes[0, 2].set_xlabel('Epoch')
        axes[0, 2].set_ylabel('Loss')
        axes[0, 2].set_title('Like Loss')
        axes[0, 2].legend()
        axes[0, 2].grid(True)
        
        # AUC曲线
        axes[1, 0].plot(epochs, self.history['val_click_auc'], 'g-', label='Click AUC')
        axes[1, 0].plot(epochs, self.history['val_like_auc'], 'orange', label='Like AUC')
        axes[1, 0].set_xlabel('Epoch')
        axes[1, 0].set_ylabel('AUC')
        axes[1, 0].set_title('Validation AUC')
        axes[1, 0].legend()
        axes[1, 0].grid(True)
        
        # Accuracy曲线
        axes[1, 1].plot(epochs, self.history['train_click_acc'], 'b-', label='Train Click Acc')
        axes[1, 1].plot(epochs, self.history['val_click_acc'], 'r-', label='Val Click Acc')
        axes[1, 1].set_xlabel('Epoch')
        axes[1, 1].set_ylabel('Accuracy')
        axes[1, 1].set_title('Click Accuracy')
        axes[1, 1].legend()
        axes[1, 1].grid(True)
        
        # Learning Rate曲线
        current_lr = self.optimizer.param_groups[0]['lr']
        axes[1, 2].plot([current_lr] * len(epochs), 'orange', label='Current LR')
        axes[1, 2].set_xlabel('Epoch')
        axes[1, 2].set_ylabel('Learning Rate')
        axes[1, 2].set_title('Learning Rate')
        axes[1, 2].legend()
        axes[1, 2].grid(True)
        
        plt.tight_layout()
        plt.savefig(save_path, dpi=150, bbox_inches='tight')
        print(f"\n📊 训练历史图已保存到: {save_path}")
        plt.show()
