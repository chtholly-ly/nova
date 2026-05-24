"""
配置文件 - 推荐系统训练参数
"""

# 数据路径
DATA_PATH = "dataset/interaction.csv"
TOY_DATASET_PATH = "dataset/toy_dataset.csv"

# 数据采样
TOY_SAMPLE_SIZE = 500000  # 快速实验：50万条（原200万）
# TOY_SAMPLE_SIZE = 2000000  # 如果需要更高精度，改为200万
# TOY_SAMPLE_SIZE = None  # 如果想使用全量600万+数据，取消注释此行
RANDOM_SEED = 42

# 模型超参数
BATCH_SIZE = 512  # 增加batch size以加速训练
LEARNING_RATE = 0.001
EPOCHS = 15  # 减少到15轮，快速验证效果（原25轮）
WEIGHT_DECAY = 5e-4  # 强力L2正则化，抑制过拟合（从1e-4提升到5e-4）

# 特征配置
NUMERICAL_FEATURES = [
    'author_fans_count', 
    'duration', 
    'age', 
    'mod_price', 
    'author_smoothed_ctr',   # 新增：平滑点击率
    'author_smoothed_like'   # 新增：平滑点赞率
]
CATEGORICAL_FEATURES = [
    # 移除 user_id 和 pid，避免数据泄露
    # 'user_id',           # ❌ 移除：会导致数据泄露
    # 'pid',               # ❌ 移除：会导致数据泄露
    'author_id',          # 作者ID（一个作者有多个视频，不会泄露）
    'category_id',        # 分类ID
    'category_level',     # 分类层级
    'parent_id',          # 父分类ID
    'root_id',            # 根分类ID
    'p_hour',             # 小时段
    'gender',             # 性别
    # 交叉特征（新增）
    'author_category',    # author_id × category_id
    'hour_gender',        # p_hour × gender
    'author_level'        # author_id × category_level
]
CLICK_TARGET = 'click'      # 点击率预测任务
LIKE_TARGET = 'cvm_like'    # 点赞率预测任务

# Embedding维度
EMBEDDING_DIM = 16

# 多任务权重（调整以改善点赞任务性能）
CLICK_LOSS_WEIGHT = 1.0
LIKE_LOSS_WEIGHT = 1.5  # 【修复问题3】降低点赞权重从3.0到1.5，缓解过拟合

# 训练配置
TRAIN_SPLIT = 0.8
VAL_SPLIT = 0.1
TEST_SPLIT = 0.1

# 设备配置
DEVICE = 'cpu'  # 'cuda' or 'cpu'
