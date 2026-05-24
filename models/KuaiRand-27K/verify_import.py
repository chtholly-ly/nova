import sys
sys.path.insert(0, "D:/转移/文档/python web/recommender system")
from src.evaluate import compute_auc, compute_logloss
print("Import successful")
labels = [0,0,1,1]
preds = [0.1,0.2,0.8,0.9]
print(f"AUC: {compute_auc(labels, preds)}")
print(f"Logloss: {compute_logloss(labels, preds)}")