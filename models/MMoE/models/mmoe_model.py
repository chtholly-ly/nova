"""
MMoE (Multi-gate Mixture-of-Experts) 多任务推荐模型
解决 Shared-Bottom 架构中的"跷跷板现象"（任务冲突问题）

核心思想：
---------
1. 多个专家网络（Experts）：每个专家学习不同的特征组合
2. 门控网络（Gates）：为每个任务动态分配专家权重
3. 任务塔（Towers）：基于加权专家输出进行任务预测

优势：
-----
- 缓解任务间的负迁移（Negative Transfer）
- 自动学习任务相关性
- 通常比 Shared-Bottom 提升 1-2% AUC
"""

import torch
import torch.nn as nn
import math
from config import *


class Expert(nn.Module):
    """
    专家网络（Expert Network）
    
    每个专家是一个独立的 MLP，学习不同的特征表示
    """
    def __init__(self, input_dim, output_dim=64):
        super(Expert, self).__init__()
        self.network = nn.Sequential(
            nn.Linear(input_dim, output_dim),
            nn.ReLU(),
            nn.Linear(output_dim, output_dim),
            nn.ReLU()
        )
    
    def forward(self, x):
        """
        Args:
            x: 输入特征 Tensor，形状 (batch_size, input_dim)
        
        Returns:
            output: 专家输出 Tensor，形状 (batch_size, output_dim)
        """
        return self.network(x)


class Gate(nn.Module):
    """
    门控网络（Gate Network）
    
    为特定任务计算专家权重分布
    使用 Softmax 确保权重和为 1
    """
    def __init__(self, input_dim, num_experts):
        super(Gate, self).__init__()
        self.gate_network = nn.Sequential(
            nn.Linear(input_dim, num_experts),
            nn.Softmax(dim=1)  # 在专家维度上做 softmax
        )
    
    def forward(self, x):
        """
        Args:
            x: 输入特征 Tensor，形状 (batch_size, input_dim)
        
        Returns:
            gate_weights: 专家权重 Tensor，形状 (batch_size, num_experts)
                         每行的和为 1
        """
        return self.gate_network(x)


class MMoEVideoNet(nn.Module):
    """
    MMoE 多任务视频推荐模型
    
    架构：
    -----
    Input → Embedding → Concat → [Expert1, Expert2, ..., ExpertN]
                                    ↓           ↓              ↓
                              Gate_click  Gate_like   (任务相关门控)
                                    ↓           ↓
                              Weighted Sum  Weighted Sum
                                    ↓           ↓
                              Click Tower   Like Tower
                                    ↓           ↓
                              Click Prob    Like Prob
    """
    
    def __init__(self, num_numerical=5, num_categorical=9, 
                 cardinalities=None, embed_dim=16, 
                 num_experts=4, expert_output_dim=32):
        """
        初始化 MMoE 模型
        
        Args:
            num_numerical: 数值特征数量，默认5
            num_categorical: 类别特征数量，默认9
            cardinalities: List[int]，每个类别特征的唯一值数量列表
            embed_dim: Embedding维度，默认16
            num_experts: 专家数量，默认4（建议3-8个）
            expert_output_dim: 每个专家的输出维度，默认32（降低以抑制过拟合）
        """
        super(MMoEVideoNet, self).__init__()
        
        # 保存配置参数
        self.num_numerical = num_numerical
        self.num_categorical = num_categorical
        self.embed_dim = embed_dim
        self.num_experts = num_experts
        self.expert_output_dim = expert_output_dim
        
        # 如果未提供cardinalities，使用默认值
        if cardinalities is None:
            cardinalities = [1000] * num_categorical
        
        self.cardinalities = cardinalities
        
        # ==========================================
        # 1. Embedding 层（动态维度）
        # ==========================================
        # 使用工业界经验公式：dim = 6 * cardinality^(1/4)
        def calculate_embedding_dim(cardinality):
            """
            根据基数动态计算Embedding维度
            公式：dim = min(6 * cardinality^(1/4), 50)
            上限50维防止过大
            """
            dim = int(6 * math.pow(cardinality, 0.25))
            return min(dim, 50)  # 设置上限
        
        # 为每个类别特征计算独立的Embedding维度
        self.embedding_dims = [calculate_embedding_dim(card) for card in cardinalities]
        
        # 创建不同维度的Embedding层
        self.embedding_layers = nn.ModuleList([
            nn.Embedding(num_embeddings=cardinality + 2, embedding_dim=self.embedding_dims[i])
            for i, cardinality in enumerate(cardinalities)
        ])
        
        # 打印Embedding维度配置
        print(f"\n  Embedding维度配置（动态计算）:")
        for i, (card, dim) in enumerate(zip(cardinalities, self.embedding_dims)):
            print(f"    特征{i}: cardinality={card:,} → embedding_dim={dim}")
        
        # ==========================================
        # 2. 输入维度计算
        # ==========================================
        # 输入维度 = 数值特征数 + Σ(每个类别特征的Embedding维度)
        input_dim = num_numerical + sum(self.embedding_dims)
        
        # ==========================================
        # 3. 专家网络层（Multiple Experts）
        # ==========================================
        # 创建 num_experts 个独立的专家网络
        self.experts = nn.ModuleList([
            Expert(input_dim, expert_output_dim)
            for _ in range(num_experts)
        ])
        
        # ==========================================
        # 4. 门控网络（Task-Specific Gates）
        # ==========================================
        # 每个任务有独立的门控网络，决定如何使用专家
        self.gate_click = Gate(input_dim, num_experts)
        self.gate_like = Gate(input_dim, num_experts)
        
        # ==========================================
        # 5. 任务塔（Task Towers）
        # ==========================================
        # 点击任务塔
        self.click_tower = nn.Sequential(
            nn.Linear(expert_output_dim, 32),
            nn.ReLU(),
            nn.Dropout(0.3),
            nn.Linear(32, 1),
            nn.Sigmoid()
        )
        
        # 点赞任务塔
        self.like_tower = nn.Sequential(
            nn.Linear(expert_output_dim, 32),
            nn.ReLU(),
            nn.Dropout(0.3),
            nn.Linear(32, 1),
            nn.Sigmoid()
        )
        
        # 初始化权重
        self._init_weights()
    
    def _init_weights(self):
        """
        权重初始化
        对所有的 Linear 层使用 Xavier 均匀分布初始化
        """
        for module in self.modules():
            if isinstance(module, nn.Linear):
                nn.init.xavier_uniform_(module.weight)
                if module.bias is not None:
                    nn.init.zeros_(module.bias)
    
    def forward(self, numerical, categorical):
        """
        前向传播
        
        Args:
            numerical: 数值特征 Tensor，形状 (batch_size, num_numerical)
            categorical: 类别特征 Tensor，形状 (batch_size, num_categorical)
        
        Returns:
            click_prob: 点击概率 Tensor，形状 (batch_size,)
            like_prob: 点赞概率 Tensor，形状 (batch_size,)
        """
        # ==========================================
        # Step 1: Embedding 映射
        # ==========================================
        embedded_features = []
        for i in range(self.num_categorical):
            cat_feature = categorical[:, i]
            
            # 处理未知类别 (-1)
            cardinality = self.cardinalities[i]
            cat_feature_mapped = torch.where(
                cat_feature == -1,
                torch.full_like(cat_feature, cardinality + 1),
                cat_feature
            )
            
            embedded = self.embedding_layers[i](cat_feature_mapped)
            embedded_features.append(embedded)
        
        # ==========================================
        # Step 2: 拼接所有特征
        # ==========================================
        stacked_embeds = torch.cat(embedded_features, dim=1)
        global_features = torch.cat([numerical, stacked_embeds], dim=1)
        # global_features 形状: (batch_size, input_dim)
        
        # ==========================================
        # Step 3: 通过所有专家网络
        # ==========================================
        # 每个专家输出形状: (batch_size, expert_output_dim)
        # 例如: (256, 64)
        expert_outputs = []
        for expert in self.experts:
            expert_out = expert(global_features)
            expert_outputs.append(expert_out)
        
        # 堆叠所有专家输出
        # expert_stack 形状: (batch_size, num_experts, expert_output_dim)
        # 例如: (256, 4, 64)
        expert_stack = torch.stack(expert_outputs, dim=1)
        
        # ==========================================
        # Step 4: 计算门控权重（任务特定）
        # ==========================================
        # 点击任务的门控权重
        # gate_weights_click 形状: (batch_size, num_experts)
        # 例如: (256, 4)，每行和为 1
        gate_weights_click = self.gate_click(global_features)
        
        # 点赞任务的门控权重
        # gate_weights_like 形状: (batch_size, num_experts)
        gate_weights_like = self.gate_like(global_features)
        
        # ==========================================
        # Step 5: 加权求和（Mixture of Experts）
        # ==========================================
        # 对于点击任务：
        # weighted_expert_click = Σ(gate_weight_i * expert_output_i)
        # 
        # 使用矩阵乘法实现批量加权求和：
        # gate_weights_click: (batch_size, 1, num_experts)
        # expert_stack: (batch_size, num_experts, expert_output_dim)
        # 结果: (batch_size, 1, expert_output_dim)
        
        # 点击任务的加权专家输出
        gate_weights_click_expanded = gate_weights_click.unsqueeze(1)
        # 形状: (batch_size, 1, num_experts)
        weighted_expert_click = torch.bmm(gate_weights_click_expanded, expert_stack)
        # 形状: (batch_size, 1, expert_output_dim)
        weighted_expert_click = weighted_expert_click.squeeze(1)
        # 形状: (batch_size, expert_output_dim)
        
        # 点赞任务的加权专家输出
        gate_weights_like_expanded = gate_weights_like.unsqueeze(1)
        weighted_expert_like = torch.bmm(gate_weights_like_expanded, expert_stack)
        weighted_expert_like = weighted_expert_like.squeeze(1)
        
        # ==========================================
        # Step 6: 通过任务塔预测
        # ==========================================
        click_prob = self.click_tower(weighted_expert_click)
        like_prob = self.like_tower(weighted_expert_like)
        
        # 去除多余维度
        click_prob = click_prob.squeeze(-1)
        like_prob = like_prob.squeeze(-1)
        
        return click_prob, like_prob
    
    def get_gate_weights(self, numerical, categorical):
        """
        获取门控权重（用于可视化分析）
        
        Returns:
            gate_weights_click: 点击任务的专家权重
            gate_weights_like: 点赞任务的专家权重
        """
        # 复用 forward 中的特征提取逻辑
        embedded_features = []
        for i in range(self.num_categorical):
            cat_feature = categorical[:, i]
            cardinality = self.cardinalities[i]
            cat_feature_mapped = torch.where(
                cat_feature == -1,
                torch.full_like(cat_feature, cardinality + 1),
                cat_feature
            )
            embedded = self.embedding_layers[i](cat_feature_mapped)
            embedded_features.append(embedded)
        
        stacked_embeds = torch.cat(embedded_features, dim=1)
        global_features = torch.cat([numerical, stacked_embeds], dim=1)
        
        gate_weights_click = self.gate_click(global_features)
        gate_weights_like = self.gate_like(global_features)
        
        return gate_weights_click, gate_weights_like


# ==========================================
# 使用示例
# ==========================================

if __name__ == "__main__":
    print("=" * 70)
    print("MMoE 多任务推荐模型测试")
    print("=" * 70)
    
    # 1. 准备测试数据
    batch_size = 32
    num_numerical = 5
    num_categorical = 9
    cardinalities = [1000, 5000, 800, 300, 3, 50, 100, 24, 2]
    embed_dim = 16
    num_experts = 4
    
    # 创建随机测试数据
    numerical_test = torch.randn(batch_size, num_numerical)
    categorical_test = torch.zeros(batch_size, num_categorical, dtype=torch.long)
    for i, card in enumerate(cardinalities):
        categorical_test[:, i] = torch.randint(0, card + 1, (batch_size,))
    
    click_target_test = torch.randint(0, 2, (batch_size,)).float()
    like_target_test = torch.randint(0, 2, (batch_size,)).float()
    
    print(f"\n输入数据形状:")
    print(f"  numerical: {numerical_test.shape}")
    print(f"  categorical: {categorical_test.shape}")
    
    # 2. 创建 MMoE 模型
    print(f"\n创建 MMoE 模型...")
    print(f"  专家数量: {num_experts}")
    model = MMoEVideoNet(
        num_numerical=num_numerical,
        num_categorical=num_categorical,
        cardinalities=cardinalities,
        embed_dim=embed_dim,
        num_experts=num_experts,
        expert_output_dim=64
    )
    
    print(f"\n模型结构:")
    print(model)
    
    # 计算参数量
    total_params = sum(p.numel() for p in model.parameters())
    trainable_params = sum(p.numel() for p in model.parameters() if p.requires_grad)
    print(f"\n总参数量: {total_params:,}")
    print(f"可训练参数量: {trainable_params:,}")
    
    # 3. 前向传播
    print(f"\n前向传播...")
    click_pred, like_pred = model(numerical_test, categorical_test)
    
    print(f"输出形状:")
    print(f"  click_pred: {click_pred.shape}")
    print(f"  like_pred: {like_pred.shape}")
    print(f"\n预测值范围:")
    print(f"  click_pred: [{click_pred.min().item():.4f}, {click_pred.max().item():.4f}]")
    print(f"  like_pred: [{like_pred.min().item():.4f}, {like_pred.max().item():.4f}]")
    
    # 4. 计算损失
    from models.multitask_model import compute_multitask_loss
    
    print(f"\n计算损失...")
    total_loss, click_loss, like_loss = compute_multitask_loss(
        click_pred, like_pred, 
        click_target_test, like_target_test,
        click_weight=1.0,
        like_weight=3.0
    )
    
    print(f"损失值:")
    print(f"  Click Loss: {click_loss.item():.4f}")
    print(f"  Like Loss:  {like_loss.item():.4f}")
    print(f"  Total Loss: {total_loss.item():.4f}")
    
    # 5. 反向传播测试
    print(f"\n反向传播测试...")
    total_loss.backward()
    print(f"  ✓ 梯度计算成功")
    
    # 6. 测试门控权重
    print(f"\n测试门控权重分析...")
    gate_click, gate_like = model.get_gate_weights(numerical_test, categorical_test)
    print(f"  点击任务门控权重形状: {gate_click.shape}")
    print(f"  点赞任务门控权重形状: {gate_like.shape}")
    print(f"\n  第一个样本的点击任务专家权重: {gate_click[0].detach().numpy()}")
    print(f"  第一个样本的点赞任务专家权重: {gate_like[0].detach().numpy()}")
    print(f"  ✓ 权重和验证 - Click: {gate_click[0].sum().item():.4f}, Like: {gate_like[0].sum().item():.4f}")
    
    print("\n" + "=" * 70)
    print("✅ MMoE 模型测试通过！")
    print("=" * 70)
    print("\n💡 提示：")
    print("  - MMoE 通过门控机制为不同任务分配不同的专家权重")
    print("  - 可以缓解 Shared-Bottom 中的任务冲突问题")
    print("  - 建议专家数量设置为 3-8 个")
    print("=" * 70)
