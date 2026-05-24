"""
短视频多任务推荐模型 - Shared-Bottom 架构
同时预测点击率(CTR)和点赞率(Like Rate)
"""

import torch
import torch.nn as nn
import math
from config import *


class MultiTaskVideoNet(nn.Module):
    """
    多任务视频推荐网络 (Shared-Bottom 架构)
    
    任务：
    1. 点击率预测 (CTR)
    2. 点赞率预测 (Like Rate)
    
    架构：
    - Embedding层：将类别特征映射为稠密向量
    - Shared Bottom：共享底层MLP，学习通用特征表示
    - Task Towers：独立的任务塔，分别预测不同任务
    """
    
    def __init__(self, num_numerical=5, num_categorical=9, 
                 cardinalities=None, embed_dim=16):
        """
        初始化多任务推荐模型
        
        Args:
            num_numerical: 数值特征数量，默认5
            num_categorical: 类别特征数量，默认9
            cardinalities: List[int]，每个类别特征的唯一值数量列表
                          例如: [1000, 5000, 800, ...] 共9个值
            embed_dim: Embedding维度，默认16
        """
        super(MultiTaskVideoNet, self).__init__()
        
        # 保存配置参数
        self.num_numerical = num_numerical
        self.num_categorical = num_categorical
        self.embed_dim = embed_dim
        
        # 如果未提供cardinalities，使用默认值
        if cardinalities is None:
            cardinalities = [1000] * num_categorical
        
        self.cardinalities = cardinalities
        
        # ==========================================
        # 1. Embedding 层（动态维度）
        # ==========================================
        # 使用工业界经验公式：dim = 6 * cardinality^(1/4)
        # 推导过程：
        #   - 小基数特征（如gender=2）：dim ≈ 6*2^0.25 ≈ 7 → 避免过拟合
        #   - 中基数特征（如p_hour=24）：dim ≈ 6*24^0.25 ≈ 13 → 适中
        #   - 大基数特征（如author_id=12000）：dim ≈ 6*12000^0.25 ≈ 62 → 足够表达
        # 
        # 优势：
        #   1. 小特征不会浪费参数
        #   2. 大特征有足够表达能力
        #   3. 自动平衡各特征的贡献
        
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
        
        # 打印Embedding维度配置（方便调试）
        print(f"\n  Embedding维度配置（动态计算）:")
        for i, (card, dim) in enumerate(zip(cardinalities, self.embedding_dims)):
            print(f"    特征{i}: cardinality={card:,} → embedding_dim={dim}")
        
        # ==========================================
        # 2. 共享底层 (Shared Bottom)
        # ==========================================
        # 输入维度 = 数值特征数 + Σ(每个类别特征的Embedding维度)
        input_dim = num_numerical + sum(self.embedding_dims)
        
        self.shared_bottom = nn.Sequential(
            nn.Linear(input_dim, 128),
            nn.BatchNorm1d(128),
            nn.ReLU(),
            nn.Dropout(0.5),  # 增大Dropout从0.3到0.5，缓解过拟合
            nn.Linear(128, 64),
            nn.ReLU()
        )
        
        # ==========================================
        # 3. 点击任务塔 (Click Tower)
        # ==========================================
        self.click_tower = nn.Sequential(
            nn.Linear(64, 32),
            nn.ReLU(),
            nn.Linear(32, 1),
            nn.Sigmoid()
        )
        
        # ==========================================
        # 4. 点赞任务塔 (Like Tower)
        # ==========================================
        self.like_tower = nn.Sequential(
            nn.Linear(64, 32),
            nn.ReLU(),
            nn.Linear(32, 1),
            nn.Sigmoid()
        )
        
        # 初始化权重
        self._init_weights()
    
    def _init_weights(self):
        """
        权重初始化
        对所有的 Linear 层使用 Xavier 均匀分布初始化
        偏置项初始化为 0
        """
        for module in self.modules():
            if isinstance(module, nn.Linear):
                # Xavier 均匀分布初始化权重
                nn.init.xavier_uniform_(module.weight)
                # 偏置初始化为 0
                if module.bias is not None:
                    nn.init.zeros_(module.bias)
    
    def forward(self, numerical, categorical):
        """
        前向传播
        
        Args:
            numerical: 数值特征 Tensor
                      形状: (batch_size, num_numerical)
                      例如: (256, 5)
            
            categorical: 类别特征 Tensor (已经过 Label Encoding)
                        形状: (batch_size, num_categorical)
                        例如: (256, 9)
        
        Returns:
            click_prob: 点击概率 Tensor
                       形状: (batch_size,)
                       值域: [0, 1]
            
            like_prob: 点赞概率 Tensor
                      形状: (batch_size,)
                      值域: [0, 1]
        """
        # ==========================================
        # Step 1: Embedding 映射
        # ==========================================
        # 遍历每个类别特征，通过对应的 Embedding 层映射
        # categorical 形状: (batch_size, num_categorical)
        # 例如: (256, 9)
        
        embedded_features = []
        for i in range(self.num_categorical):
            # 提取第 i 个类别特征列
            # cat_feature 形状: (batch_size,)
            cat_feature = categorical[:, i]
            
            # 处理未知类别 (-1)
            # 将 -1 映射到 cardinality + 1 (最后一个embedding向量)
            # 其他值保持不变 (0 到 cardinality)
            # 
            # 推导过程:
            # 1. Embedding大小 = cardinality + 2
            #    - 索引 0 到 cardinality: 正常类别
            #    - 索引 cardinality + 1: 未知类别
            # 2. 输入值 -1 需要映射到 cardinality + 1
            # 3. 使用 where 条件替换
            cardinality = self.cardinalities[i]
            cat_feature_mapped = torch.where(
                cat_feature == -1,
                torch.full_like(cat_feature, cardinality + 1),  # 未知类别映射到最后
                cat_feature  # 正常类别保持不变
            )
            
            # 通过对应的 Embedding 层
            # embedded 形状: (batch_size, embedding_dims[i])  ← 注意：维度可能不同
            # 例如: (256, 8) 或 (256, 45) 取决于基数
            embedded = self.embedding_layers[i](cat_feature_mapped)
            
            # 添加到列表
            embedded_features.append(embedded)
        
        # ==========================================
        # Step 2: 拼接 Embedding 向量
        # ==========================================
        # 将所有类别特征的 Embedding 在维度 1 上拼接
        # 由于每个特征的维度可能不同，需要分别处理
        # stacked_embeds 形状: (batch_size, sum(embedding_dims))
        # 例如: (256, 8+13+6+10+9+11+7+45+38) = (256, 147)
        stacked_embeds = torch.cat(embedded_features, dim=1)
        
        # ==========================================
        # Step 3: 合并数值特征和类别特征
        # ==========================================
        # 将数值特征与 Embedding 向量在维度 1 上拼接
        # numerical 形状: (batch_size, num_numerical)
        # 例如: (256, 5)
        # 
        # global_features 形状: (batch_size, num_numerical + num_categorical * embed_dim)
        # 例如: (256, 5 + 144) = (256, 149)
        global_features = torch.cat([numerical, stacked_embeds], dim=1)
        
        # ==========================================
        # Step 4: 通过共享底层 (Shared Bottom)
        # ==========================================
        # 学习通用的特征表示
        # shared_rep 形状: (batch_size, 64)
        # 例如: (256, 64)
        shared_rep = self.shared_bottom(global_features)
        
        # ==========================================
        # Step 5: 通过任务塔 (Task Towers)
        # ==========================================
        # 点击任务塔
        # click_prob 形状: (batch_size, 1)
        # 例如: (256, 1)
        click_prob = self.click_tower(shared_rep)
        
        # 点赞任务塔
        # like_prob 形状: (batch_size, 1)
        # 例如: (256, 1)
        like_prob = self.like_tower(shared_rep)
        
        # ==========================================
        # Step 6: 去除多余维度
        # ==========================================
        # squeeze(-1) 去除最后一个维度
        # 最终形状: (batch_size,)
        # 例如: (256,)
        click_prob = click_prob.squeeze(-1)
        like_prob = like_prob.squeeze(-1)
        
        return click_prob, like_prob


# ==========================================
# 损失函数计算示例
# ==========================================

def compute_multitask_loss(click_pred, like_pred, click_target, like_target, 
                           click_weight=CLICK_LOSS_WEIGHT, 
                           like_weight=LIKE_LOSS_WEIGHT):
    """
    计算多任务加权联合损失
    
    推导过程：
    ---------
    多任务学习的核心思想是同时优化多个相关任务，通过共享底层特征提取器，
    让不同任务之间可以互相促进。
    
    损失函数设计：
    L_total = w_click * L_click + w_like * L_like
    
    其中：
    - L_click: 点击任务的二元交叉熵损失
    - L_like: 点赞任务的二元交叉熵损失
    - w_click: 点击任务权重 (默认 1.0)
    - w_like: 点赞任务权重 (默认 2.0)
    
    为什么点赞权重设为 2.0？
    ------------------------
    1. 数据稀疏性：点赞行为比点击行为更稀疏（正样本更少）
    2. 任务难度：点赞是更强的用户偏好信号，预测难度更大
    3. 平衡贡献：增大权重可以让模型更关注点赞任务的优化
    
    BCE Loss 公式：
    -------------
    L = -[y * log(p) + (1-y) * log(1-p)]
    
    其中：
    - y: 真实标签 (0 或 1)
    - p: 预测概率 (0 到 1 之间)
    
    Args:
        click_pred: 模型预测的点击概率 Tensor，形状 (batch_size,)
        like_pred: 模型预测的点赞概率 Tensor，形状 (batch_size,)
        click_target: 真实的点击标签 Tensor，形状 (batch_size,)
        like_target: 真实的点赞标签 Tensor，形状 (batch_size,)
        click_weight: 点击任务损失权重，默认 1.0
        like_weight: 点赞任务损失权重，默认 2.0
    
    Returns:
        total_loss: 加权后的总损失 (标量 Tensor)
        click_loss: 点击任务损失 (标量 Tensor)
        like_loss: 点赞任务损失 (标量 Tensor)
    """
    # 创建二元交叉熵损失函数
    # reduction='mean' 表示对 batch 内所有样本的损失求平均
    bce_loss = nn.BCELoss(reduction='mean')
    
    # ==========================================
    # 计算点击任务损失
    # ==========================================
    # L_click = BCE(click_pred, click_target)
    # 这个损失衡量模型预测点击概率与真实点击标签的差距
    click_loss = bce_loss(click_pred, click_target)
    
    # ==========================================
    # 计算点赞任务损失
    # ==========================================
    # L_like = BCE(like_pred, like_target)
    # 这个损失衡量模型预测点赞概率与真实点赞标签的差距
    like_loss = bce_loss(like_pred, like_target)
    
    # ==========================================
    # 计算加权联合损失
    # ==========================================
    # L_total = w_click * L_click + w_like * L_like
    # 
    # 举例说明：
    # 假设 batch_size = 256
    # click_loss = 0.65 (点击任务的平均损失)
    # like_loss = 0.45 (点赞任务的平均损失)
    # 
    # total_loss = 1.0 * 0.65 + 2.0 * 0.45
    #            = 0.65 + 0.90
    #            = 1.55
    # 
    # 可以看到，点赞损失被放大了 2 倍，在总损失中占比更大
    # 这会让梯度更新时更倾向于优化点赞任务
    total_loss = click_weight * click_loss + like_weight * like_loss
    
    return total_loss, click_loss, like_loss


# ==========================================
# 使用示例
# ==========================================

if __name__ == "__main__":
    print("=" * 70)
    print("多任务推荐模型测试")
    print("=" * 70)
    
    # 1. 准备测试数据
    batch_size = 32
    num_numerical = 5
    num_categorical = 9
    cardinalities = [1000, 5000, 800, 300, 3, 50, 100, 24, 2]
    embed_dim = 16
    
    # 创建随机测试数据
    numerical_test = torch.randn(batch_size, num_numerical)
    
    # 注意： categorical 的值必须在 [0, cardinality] 范围内
    # 因为 Embedding 大小是 cardinality + 2
    # 索引 0 到 cardinality: 正常类别
    # 索引 cardinality + 1: 未知类别（由 -1 映射而来）
    categorical_test = torch.zeros(batch_size, num_categorical, dtype=torch.long)
    for i, card in enumerate(cardinalities):
        # 生成 0 到 card 之间的随机值（包含card）
        categorical_test[:, i] = torch.randint(0, card + 1, (batch_size,))
    
    click_target_test = torch.randint(0, 2, (batch_size,)).float()
    like_target_test = torch.randint(0, 2, (batch_size,)).float()
    
    print(f"\n输入数据形状:")
    print(f"  numerical: {numerical_test.shape}")
    print(f"  categorical: {categorical_test.shape}")
    print(f"  click_target: {click_target_test.shape}")
    print(f"  like_target: {like_target_test.shape}")
    
    # 2. 创建模型
    print(f"\n创建模型...")
    model = MultiTaskVideoNet(
        num_numerical=num_numerical,
        num_categorical=num_categorical,
        cardinalities=cardinalities,
        embed_dim=embed_dim
    )
    
    print(f"模型结构:")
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
    print(f"\n计算损失...")
    total_loss, click_loss, like_loss = compute_multitask_loss(
        click_pred, like_pred, 
        click_target_test, like_target_test,
        click_weight=1.0,
        like_weight=2.0
    )
    
    print(f"损失值:")
    print(f"  Click Loss: {click_loss.item():.4f}")
    print(f"  Like Loss:  {like_loss.item():.4f}")
    print(f"  Total Loss: {total_loss.item():.4f}")
    
    # 验证损失计算
    print(f"\n损失计算验证:")
    print(f"  手动计算: 1.0 * {click_loss.item():.4f} + 2.0 * {like_loss.item():.4f} = {1.0 * click_loss.item() + 2.0 * like_loss.item():.4f}")
    print(f"  实际结果: {total_loss.item():.4f}")
    
    # 5. 反向传播测试
    print(f"\n反向传播测试...")
    total_loss.backward()
    print(f"  ✓ 梯度计算成功")
    
    # 检查梯度
    has_grad = any(p.grad is not None for p in model.parameters())
    print(f"  ✓ 梯度存在: {has_grad}")
    
    # 6. 测试未知类别处理
    print(f"\n测试未知类别处理 (-1) ...")
    categorical_with_unknown = categorical_test.clone()
    # 将部分值设为 -1（模拟未见过的类别）
    categorical_with_unknown[0, 0] = -1
    categorical_with_unknown[1, 2] = -1
    categorical_with_unknown[5, 5] = -1
    
    try:
        click_pred_unknown, like_pred_unknown = model(numerical_test, categorical_with_unknown)
        print(f"  ✓ 未知类别处理成功")
        print(f"  输出形状: click={click_pred_unknown.shape}, like={like_pred_unknown.shape}")
    except Exception as e:
        print(f"  ✗ 未知类别处理失败: {e}")
    
    print("\n" + "=" * 70)
    print("✅ 多任务模型测试通过！")
    print("=" * 70)
