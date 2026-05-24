"""
PyTorch Dataset和DataLoader
- 自定义Dataset类
- 创建DataLoader
- 数据划分（训练集/验证集/测试集）
"""

import torch
from torch.utils.data import Dataset, DataLoader
import numpy as np
from sklearn.model_selection import train_test_split
from config import *


class RecommendationDataset(Dataset):
    """
    推荐系统数据集（支持多任务）
    """
    def __init__(self, numerical_features, categorical_features, click_targets, like_targets):
        """
        Args:
            numerical_features: 数值特征数组 (n_samples, n_num_features)
            categorical_features: 类别特征数组 (n_samples, n_cat_features)
            click_targets: 点击标签数组 (n_samples,)
            like_targets: 点赞标签数组 (n_samples,)
        """
        self.numerical_features = torch.FloatTensor(numerical_features)
        self.categorical_features = torch.LongTensor(categorical_features)
        self.click_targets = torch.FloatTensor(click_targets)
        self.like_targets = torch.FloatTensor(like_targets)
    
    def __len__(self):
        return len(self.click_targets)
    
    def __getitem__(self, idx):
        return {
            'numerical': self.numerical_features[idx],
            'categorical': self.categorical_features[idx],
            'click_target': self.click_targets[idx],
            'like_target': self.like_targets[idx]
        }


def create_dataloaders(df):
    """
    创建训练、验证、测试集的DataLoader
    ⚠️ 重要：先划分数据集，再对类别特征进行Label Encoding，避免数据泄露
    
    Args:
        df: 清洗后的DataFrame（未编码）
    
    Returns:
        train_loader, val_loader, test_loader, label_encoders, scaler
    """
    print("\n" + "=" * 60)
    print("Step 5: 数据划分和特征编码")
    print("=" * 60)
    
    # ==========================================
    # Step 5.1: 先划分数据集
    # ==========================================
    print("\nStep 5.1: 划分训练/验证/测试集")
    
    # 提取原始特征（未编码）
    numerical_data = df[NUMERICAL_FEATURES].values
    categorical_data_raw = df[CATEGORICAL_FEATURES]  # 保持DataFrame格式
    click_targets = df[CLICK_TARGET].values
    like_targets = df[LIKE_TARGET].values
    
    # 先划分训练+验证集和测试集
    X_num_trainval, X_num_test, cat_trainval, cat_test, \
    y_click_trainval, y_click_test, y_like_trainval, y_like_test = train_test_split(
        numerical_data, categorical_data_raw, click_targets, like_targets,
        test_size=TEST_SPLIT,
        random_state=RANDOM_SEED,
        stratify=click_targets
    )
    
    # 再从训练+验证集中划分训练集和验证集
    val_ratio = VAL_SPLIT / (TRAIN_SPLIT + VAL_SPLIT)
    X_num_train, X_num_val, cat_train, cat_val, \
    y_click_train, y_click_val, y_like_train, y_like_val = train_test_split(
        X_num_trainval, cat_trainval, y_click_trainval, y_like_trainval,
        test_size=val_ratio,
        random_state=RANDOM_SEED,
        stratify=y_click_trainval
    )
    
    print(f"\n数据划分:")
    print(f"  训练集: {len(y_click_train):,} 条 ({len(y_click_train)/len(click_targets)*100:.1f}%)")
    print(f"  验证集: {len(y_click_val):,} 条 ({len(y_click_val)/len(click_targets)*100:.1f}%)")
    print(f"  测试集: {len(y_click_test):,} 条 ({len(y_click_test)/len(click_targets)*100:.1f}%)")
    
    # ==========================================
    # Step 5.2: 对类别特征进行Label Encoding
    # ⚠️ 只在训练集上fit，然后transform所有集合
    # ⚠️ 处理未见过的类别：映射为特殊值
    # ==========================================
    print("\nStep 5.2: Label Encoding (只在训练集上fit)")
    from sklearn.preprocessing import LabelEncoder
    
    label_encoders = {}
    categorical_features_list = []  # 存储编码后的数组
    
    total_cols = len(CATEGORICAL_FEATURES)
    for idx, col in enumerate(CATEGORICAL_FEATURES, 1):
        print(f"  [{idx}/{total_cols}] 正在编码: {col}...")
        le = LabelEncoder()
        
        # 在训练集上 fit
        train_col = cat_train[col].astype(str)
        le.fit(train_col)
        
        # transform 训练集（直接使用sklearn的transform，很快）
        cat_train_encoded = le.transform(train_col)
        
        # 优化的transform函数：使用字典映射代替循环
        def transform_with_unknown_fast(encoder, data):
            """
            快速转换：使用字典映射，避免逐元素循环
            
            推导过程：
            1. 创建 {类别值: 编码} 的字典映射
            2. 使用 pandas/numpy 的向量化操作批量替换
            3. 未见的类别统一映射为 -1
            
            性能对比：
            - 旧方法：逐元素循环 + 每次调用transform → O(n²)
            - 新方法：字典查找 + 向量化 → O(n)
            """
            data_str = data.astype(str)
            
            # 创建映射字典：{类别值: 编码}
            class_to_code = {cls: code for code, cls in enumerate(encoder.classes_)}
            
            # 使用列表推导式 + get方法（带默认值）
            # 如果类别在字典中，返回编码；否则返回 -1
            encoded = np.array([class_to_code.get(val, -1) for val in data_str], dtype=int)
            
            return encoded
        
        cat_val_encoded = transform_with_unknown_fast(le, cat_val[col])
        cat_test_encoded = transform_with_unknown_fast(le, cat_test[col])
        
        label_encoders[col] = le
        categorical_features_list.append({
            'train': cat_train_encoded,
            'val': cat_val_encoded,
            'test': cat_test_encoded
        })
        
        # 统计未见类别的数量
        val_unknown = (cat_val_encoded == -1).sum()
        test_unknown = (cat_test_encoded == -1).sum()
        print(f"    ✓ 完成: {len(le.classes_)} 个唯一值, "
              f"验证集未知={val_unknown}, 测试集未知={test_unknown}")
    
    # 堆叠所有类别特征
    X_cat_train = np.column_stack([feat['train'] for feat in categorical_features_list])
    X_cat_val = np.column_stack([feat['val'] for feat in categorical_features_list])
    X_cat_test = np.column_stack([feat['test'] for feat in categorical_features_list])
    
    print(f"\n编码后形状:")
    print(f"  训练集: {X_cat_train.shape}")
    print(f"  验证集: {X_cat_val.shape}")
    print(f"  测试集: {X_cat_test.shape}")
    
    # ==========================================
    # Step 5.3: 数值特征标准化
    # ⚠️ 只在训练集上fit
    # ==========================================
    print("\nStep 5.3: 数值特征标准化 (只在训练集上fit)")
    from sklearn.preprocessing import StandardScaler
    
    scaler = StandardScaler()
    
    # 在训练集上 fit
    X_num_train = scaler.fit_transform(X_num_train)
    # transform 验证集和测试集
    X_num_val = scaler.transform(X_num_val)
    X_num_test = scaler.transform(X_num_test)
    
    print(f"标准化完成")
    
    # ==========================================
    # Step 5.4: 创建Dataset和DataLoader
    # ==========================================
    print("\nStep 5.4: 创建DataLoader")
    
    # 创建Dataset
    train_dataset = RecommendationDataset(X_num_train, X_cat_train, y_click_train, y_like_train)
    val_dataset = RecommendationDataset(X_num_val, X_cat_val, y_click_val, y_like_val)
    test_dataset = RecommendationDataset(X_num_test, X_cat_test, y_click_test, y_like_test)
    
    # 创建DataLoader
    train_loader = DataLoader(
        train_dataset,
        batch_size=BATCH_SIZE,
        shuffle=True,
        num_workers=0,
        pin_memory=False
    )
    
    val_loader = DataLoader(
        val_dataset,
        batch_size=BATCH_SIZE,
        shuffle=False,
        num_workers=0,
        pin_memory=False
    )
    
    test_loader = DataLoader(
        test_dataset,
        batch_size=BATCH_SIZE,
        shuffle=False,
        num_workers=0,
        pin_memory=False
    )
    
    print(f"\nDataLoader创建完成:")
    print(f"  训练集batch数: {len(train_loader)}")
    print(f"  验证集batch数: {len(val_loader)}")
    print(f"  测试集batch数: {len(test_loader)}")
    
    return train_loader, val_loader, test_loader, label_encoders, scaler


if __name__ == "__main__":
    # 测试代码
    from data_preprocessing import prepare_dataset
    
    df, _, _ = prepare_dataset()
    train_loader, val_loader, test_loader = create_dataloaders(df)
    
    # 测试一个batch
    batch = next(iter(train_loader))
    print("\n" + "=" * 60)
    print("Batch数据示例")
    print("=" * 60)
    print(f"Numerical features shape: {batch['numerical'].shape}")
    print(f"Categorical features shape: {batch['categorical'].shape}")
    print(f"Target shape: {batch['target'].shape}")
    print(f"Target distribution: 0={((batch['target']==0).sum()).item()}, 1={((batch['target']==1).sum()).item()}")
    
    print("\n✅ DataLoader测试通过！")
