"""
数据预处理模块
- 读取原始数据
- 抽样创建玩具数据集
- 数据清洗
- Label Encoding
- 特征工程
"""

import pandas as pd
import numpy as np
from sklearn.preprocessing import LabelEncoder
import os
from config import *


def load_and_sample_data():
    """
    读取interaction.csv并抽样创建玩具数据集
    """
    print("=" * 60)
    print("Step 1: 加载数据并抽样")
    print("=" * 60)
    
    # 检查是否已有玩具数据集
    if os.path.exists(TOY_DATASET_PATH):
        print(f"发现已存在的玩具数据集: {TOY_DATASET_PATH}")
        df = pd.read_csv(TOY_DATASET_PATH)
        print(f"玩具数据集大小: {len(df)} 条记录")
        return df
    
    # 读取原始数据
    print(f"正在读取原始数据: {DATA_PATH}...")
    df_full = pd.read_csv(DATA_PATH)
    print(f"原始数据大小: {len(df_full):,} 条记录")
    
    # 随机抽样
    if len(df_full) > TOY_SAMPLE_SIZE:
        print(f"随机抽样 {TOY_SAMPLE_SIZE:,} 条记录...")
        df_toy = df_full.sample(n=TOY_SAMPLE_SIZE, random_state=RANDOM_SEED)
    else:
        print(f"原始数据不足 {TOY_SAMPLE_SIZE} 条，使用全部数据")
        df_toy = df_full.copy()
    
    # 保存玩具数据集
    df_toy.to_csv(TOY_DATASET_PATH, index=False)
    print(f"玩具数据集已保存到: {TOY_DATASET_PATH}")
    print(f"玩具数据集大小: {len(df_toy):,} 条记录")
    
    return df_toy


def clean_data(df):
    """
    数据清洗：处理空值、异常值
    """
    print("\n" + "=" * 60)
    print("Step 2: 数据清洗")
    print("=" * 60)
    
    initial_size = len(df)
    print(f"清洗前数据量: {initial_size:,}")
    
    # 检查缺失值
    missing = df.isnull().sum()
    missing_cols = missing[missing > 0]
    if len(missing_cols) > 0:
        print("\n发现缺失值:")
        for col, count in missing_cols.items():
            print(f"  {col}: {count} ({count/len(df)*100:.2f}%)")
        
        # 填充数值型缺失值为中位数
        numerical_cols = df.select_dtypes(include=[np.number]).columns
        for col in numerical_cols:
            if df[col].isnull().any():
                median_val = df[col].median()
                df[col].fillna(median_val, inplace=True)
                print(f"  {col} 缺失值已用中位数 {median_val} 填充")
        
        # 填充类别型缺失值为众数或'unknown'
        categorical_cols = df.select_dtypes(include=['object']).columns
        for col in categorical_cols:
            if df[col].isnull().any():
                mode_val = df[col].mode()[0] if len(df[col].mode()) > 0 else 'unknown'
                df[col].fillna(mode_val, inplace=True)
                print(f"  {col} 缺失值已用众数 '{mode_val}' 填充")
    
    # 处理异常值：观看时长不能超过视频时长
    invalid_watch = df[df['watch_time'] > df['duration']]
    if len(invalid_watch) > 0:
        print(f"\n发现 {len(invalid_watch)} 条异常记录 (watch_time > duration)")
        # 将watch_time修正为duration
        df.loc[df['watch_time'] > df['duration'], 'watch_time'] = df.loc[
            df['watch_time'] > df['duration'], 'duration'
        ]
        print("已将watch_time修正为duration")
    
    # 移除负值
    for col in ['watch_time', 'duration', 'author_fans_count', 'age', 'mod_price']:
        if col in df.columns:
            negative_count = (df[col] < 0).sum()
            if negative_count > 0:
                print(f"{col} 有 {negative_count} 条负值记录，已移除")
                df = df[df[col] >= 0]
    
    final_size = len(df)
    removed = initial_size - final_size
    print(f"\n清洗后数据量: {final_size:,} (移除了 {removed:,} 条记录)")
    
    return df


def encode_categorical_features(df):
    """
    对类别特征进行Label Encoding
    """
    print("\n" + "=" * 60)
    print("Step 3: Label Encoding")
    print("=" * 60)
    
    label_encoders = {}
    
    for col in CATEGORICAL_FEATURES:
        if col in df.columns:
            le = LabelEncoder()
            # 处理可能的缺失值
            df[col] = df[col].astype(str)
            df[col] = le.fit_transform(df[col])
            label_encoders[col] = le
            print(f"  {col}: {len(le.classes_)} 个唯一值 -> 编码范围 [0, {len(le.classes_)-1}]")
    
    return df, label_encoders


def create_cross_features(df):
    """
    创建交叉特征（Feature Cross）
    
    交叉特征的推导过程：
    -----------------
    1. 为什么需要交叉特征？
       - 单一特征可能无法捕捉复杂的交互关系
       - 例如：author_id 和 category_id 的组合可以表示“某作者在某个分类的表现”
       - 这种组合信息对点击/点赞预测很有价值
    
    2. 交叉特征的设计原则：
       - 选择业务上有意义的组合
       - 避免过多交叉导致维度爆炸
       - 优先交叉类别特征（因为数值特征已经通过MLP学习交互）
    
    3. 本项目的交叉特征：
       - author_category: author_id × category_id（作者-分类交叉）
       - hour_gender: p_hour × gender（时间段-性别交叉）
       - author_level: author_id × category_level（作者-分类层级交叉）
    
    Args:
        df: 原始DataFrame（未编码）
    
    Returns:
        df: 添加了交叉特征的DataFrame
    """
    print("\n" + "=" * 60)
    print("Step 2.5: 创建交叉特征")
    print("=" * 60)
    
    initial_cols = len(df.columns)
    
    # 交叉特征 1: author_id × category_id
    # 业务含义：某个作者在某个分类下的表现
    if 'author_id' in df.columns and 'category_id' in df.columns:
        df['author_category'] = df['author_id'].astype(str) + '_' + df['category_id'].astype(str)
        print(f"  ✓ 创建 author_category (author_id × category_id)")
    
    # 交叉特征 2: p_hour × gender
    # 业务含义：不同性别在不同时间段的观看偏好
    if 'p_hour' in df.columns and 'gender' in df.columns:
        df['hour_gender'] = df['p_hour'].astype(str) + '_' + df['gender'].astype(str)
        print(f"  ✓ 创建 hour_gender (p_hour × gender)")
    
    # 交叉特征 3: author_id × category_level
    # 业务含义：作者在不同分类层级的表现
    if 'author_id' in df.columns and 'category_level' in df.columns:
        df['author_level'] = df['author_id'].astype(str) + '_' + df['category_level'].astype(str)
        print(f"  ✓ 创建 author_level (author_id × category_level)")
    
    new_cols = len(df.columns) - initial_cols
    print(f"\n  共创建 {new_cols} 个交叉特征")
    print(f"  当前总列数: {len(df.columns)}")
    
    return df


def create_smoothed_features(df):
    """
    创建贝叶斯平滑特征 (Bayesian Smoothing)
    
    推导过程：
    ---------
    直接使用原始比率（如 author_click_rate = clicks / impressions）存在严重问题：
    1. 稀疏性偏差：如果一个作者只有 1 次曝光且点击了，原始比率为 100%，这显然不可靠。
    2. 噪声干扰：小样本数据的波动会极大影响模型训练。
    
    贝叶斯平滑公式：
    smoothed_rate = (count_positive + alpha) / (count_total + beta)
    
    其中：
    - alpha: 全局正样本先验计数
    - beta: 全局总样本先验计数
    - 随着样本量增加，平滑后的值会逐渐趋近于真实比率。
    """
    print("\n" + "=" * 60)
    print("Step 2.6: 创建贝叶斯平滑特征")
    print("=" * 60)
    
    # 计算全局先验参数 (alpha, beta)
    # alpha = mean(click) * beta, 这里简单取全局均值作为参考
    global_click_mean = df['click'].mean()
    global_like_mean = df['cvm_like'].mean()
    
    # 设定先验强度 (beta 越大，越倾向于全局均值)
    beta_click = 100
    alpha_click = global_click_mean * beta_click
    
    beta_like = 100
    alpha_like = global_like_mean * beta_like
    
    # 1. 作者维度的平滑点击率
    author_stats = df.groupby('author_id')['click'].agg(['sum', 'count']).reset_index()
    author_stats.columns = ['author_id', 'author_clicks', 'author_impressions']
    
    # 应用平滑公式
    author_stats['author_smoothed_ctr'] = (author_stats['author_clicks'] + alpha_click) / \
                                          (author_stats['author_impressions'] + beta_click)
    
    # 2. 作者维度的平滑点赞率
    author_like_stats = df.groupby('author_id')['cvm_like'].agg(['sum', 'count']).reset_index()
    author_like_stats.columns = ['author_id', 'author_likes', 'author_impressions_like']
    author_like_stats['author_smoothed_like'] = (author_like_stats['author_likes'] + alpha_like) / \
                                                (author_like_stats['author_impressions_like'] + beta_like)
    
    # 合并回原表
    df = df.merge(author_stats[['author_id', 'author_smoothed_ctr']], on='author_id', how='left')
    df = df.merge(author_like_stats[['author_id', 'author_smoothed_like']], on='author_id', how='left')
    
    print(f"  ✓ 已添加 author_smoothed_ctr (均值: {df['author_smoothed_ctr'].mean():.4f})")
    print(f"  ✓ 已添加 author_smoothed_like (均值: {df['author_smoothed_like'].mean():.4f})")
    
    return df

def normalize_numerical_features(df):
    """
    对数值特征进行归一化
    """
    print("\n" + "=" * 60)
    print("Step 4: 数值特征归一化")
    print("=" * 60)
    
    from sklearn.preprocessing import StandardScaler
    
    scaler = StandardScaler()
    
    # 只对有意义的数值特征进行归一化（排除target和id类）
    features_to_normalize = ['author_fans_count', 'age', 'mod_price']
    
    for col in features_to_normalize:
        if col in df.columns:
            original_mean = df[col].mean()
            original_std = df[col].std()
            df[col] = scaler.fit_transform(df[[col]])
            print(f"  {col}: mean={original_mean:.2f}, std={original_std:.2f} -> 标准化完成")
    
    return df, scaler


def prepare_dataset():
    """
    完整的数据准备流程
    注意：为了避免数据泄露，应该先划分数据集，再对训练集进行编码
    """
    print("\n🚀 开始数据预处理流程\n")
    
    # Step 1: 加载和抽样
    df = load_and_sample_data()
    
    # Step 2: 数据清洗
    df = clean_data(df)
    
    # Step 2.5: 创建交叉特征（新增）
    df = create_cross_features(df)
    
    # Step 2.6: 创建贝叶斯平滑特征（修复 KeyError）
    df = create_smoothed_features(df)
    
    # ⚠️ 重要修改：先不编码，直接返回原始数据
    # Label Encoding 应该在 dataset_module 中，在数据划分后进行
    
    # 打印数据统计信息
    print("\n" + "=" * 60)
    print("数据概览")
    print("=" * 60)
    print(f"总记录数: {len(df):,}")
    print(f"\n点击任务 (Click):")
    print(f"  正样本 (click=1): {(df[CLICK_TARGET] == 1).sum():,} ({(df[CLICK_TARGET]==1).mean()*100:.2f}%)")
    print(f"  负样本 (click=0): {(df[CLICK_TARGET] == 0).sum():,} ({(df[CLICK_TARGET]==0).mean()*100:.2f}%)")
    print(f"\n点赞任务 (Like):")
    print(f"  正样本 (like=1): {(df[LIKE_TARGET] == 1).sum():,} ({(df[LIKE_TARGET]==1).mean()*100:.2f}%)")
    print(f"  负样本 (like=0): {(df[LIKE_TARGET] == 0).sum():,} ({(df[LIKE_TARGET]==0).mean()*100:.2f}%)")
    print(f"\n特征数量:")
    print(f"  数值特征: {len(NUMERICAL_FEATURES)}")
    print(f"  类别特征: {len(CATEGORICAL_FEATURES)}")
    
    # 保存清洗后的数据（未编码）
    processed_path = "dataset/toy_dataset_cleaned.csv"
    df.to_csv(processed_path, index=False)
    print(f"\n清洗后的数据已保存到: {processed_path}")
    
    return df, None, None  # 暂时不返回encoder和scaler


if __name__ == "__main__":
    df, label_encoders, scaler = prepare_dataset()
    print("\n✅ 数据预处理完成！")
