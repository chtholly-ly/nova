try:
    import sklearn
    print(f"scikit-learn version: {sklearn.__version__}")
except ImportError as e:
    print(f"ImportError: {e}")
try:
    from sklearn.metrics import roc_auc_score, log_loss
    print("Successfully imported roc_auc_score and log_loss")
except ImportError as e:
    print(f"ImportError: {e}")