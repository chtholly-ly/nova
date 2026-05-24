import torch
import torch.nn as nn
import torch.nn.functional as F
import torch.nn.init as init

TASK_NAMES = ["click", "long_view", "like"]


class DINAttention(nn.Module):
    """Deep Interest Network attention: target video attends over user history."""

    def __init__(self, embed_dim, hidden_dim=32):
        super().__init__()
        self.attn = nn.Sequential(
            nn.Linear(embed_dim * 4, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, 1),
        )

    def forward(self, target_emb, history_embs, mask):
        """
        target_emb:  (B, D)        — candidate video embedding
        history_embs: (B, T, D)    — historical video embeddings
        mask:         (B, T)       — 1=valid, 0=padding
        Returns: (B, D) weighted sum of history embeddings.
        """
        B, T, D = history_embs.shape
        target_expand = target_emb.unsqueeze(1).expand(-1, T, -1)   # (B, T, D)

        interact = torch.cat([
            history_embs,
            target_expand,
            history_embs - target_expand,
            history_embs * target_expand,
        ], dim=-1)  # (B, T, 4D)

        scores = self.attn(interact).squeeze(-1)   # (B, T)
        scores = scores.masked_fill(mask == 0, -1e9)
        weights = F.softmax(scores, dim=-1)         # (B, T)
        pooled = torch.sum(history_embs * weights.unsqueeze(-1), dim=1)  # (B, D)
        return pooled


class KuaiShouNeuMF(nn.Module):
    """Multi-task Neural MF with optional DIN for user behavior sequences."""

    def __init__(
        self,
        num_users,
        num_videos,
        user_feat_dim,
        video_feat_dim,
        embed_dim=64,
        user_feat_hidden=32,
        video_feat_hidden=32,
        mlp_dims=None,
        dropout=0.2,
        task_names=None,
        use_bn=True,
        use_din=False,
        max_seq_len=20,
        din_hidden=32,
    ):
        super().__init__()
        self.num_users = num_users
        self.num_videos = num_videos
        self.use_din = use_din
        self.max_seq_len = max_seq_len

        if mlp_dims is None:
            mlp_dims = [128, 64, 32]
        if task_names is None:
            task_names = TASK_NAMES
        self.task_names = list(task_names)
        self.num_tasks = len(self.task_names)

        # ID Embeddings
        self.user_embedding = nn.Embedding(num_users, embed_dim)
        self.video_embedding = nn.Embedding(num_videos, embed_dim)

        # User feature processing
        self.user_feat_net = nn.Sequential(
            nn.Linear(user_feat_dim, user_feat_hidden),
            nn.ReLU(),
            nn.Dropout(dropout),
        )

        # Video feature processing
        self.video_feat_net = nn.Sequential(
            nn.Linear(video_feat_dim, video_feat_hidden),
            nn.ReLU(),
            nn.Dropout(dropout),
        )

        # DIN attention over user history
        if use_din:
            self.din = DINAttention(embed_dim, hidden_dim=din_hidden)

        # Shared MLP
        mlp_input_dim = embed_dim * 2 + user_feat_hidden + video_feat_hidden
        if use_din:
            mlp_input_dim += embed_dim  # DIN pooled history vector
        mlp_layers = []
        prev_dim = mlp_input_dim
        for dim in mlp_dims:
            mlp_layers.append(nn.Linear(prev_dim, dim))
            if use_bn:
                mlp_layers.append(nn.BatchNorm1d(dim))
            mlp_layers.append(nn.ReLU())
            mlp_layers.append(nn.Dropout(dropout))
            prev_dim = dim
        self.mlp = nn.Sequential(*mlp_layers)
        self.shared_dim = prev_dim

        # Task-specific output heads
        self.task_heads = nn.ModuleDict()
        for name in self.task_names:
            self.task_heads[name] = nn.Linear(self.shared_dim, 1)

        self._init_weights()

    def _init_weights(self):
        init.xavier_uniform_(self.user_embedding.weight)
        init.xavier_uniform_(self.video_embedding.weight)
        for module in self.modules():
            if isinstance(module, nn.Linear):
                init.xavier_uniform_(module.weight)
                if module.bias is not None:
                    init.zeros_(module.bias)

    def forward(self, user_ids, video_ids, user_features, video_features,
                history_video_ids=None, history_mask=None):
        user_emb = self.user_embedding(user_ids)
        video_emb = self.video_embedding(video_ids)
        user_feat_emb = self.user_feat_net(user_features)
        video_feat_emb = self.video_feat_net(video_features)

        parts = [user_emb, video_emb, user_feat_emb, video_feat_emb]

        if self.use_din and history_video_ids is not None and history_mask is not None:
            history_embs = self.video_embedding(history_video_ids)
            din_pooled = self.din(video_emb, history_embs, history_mask)
            parts.append(din_pooled)
        elif self.use_din:
            # Placeholder when no history available (e.g. cold-start users)
            parts.append(torch.zeros(user_emb.size(0), self.video_embedding.embedding_dim,
                                     device=user_emb.device))

        shared = torch.cat(parts, dim=-1)
        shared = self.mlp(shared)

        outputs = {}
        for name in self.task_names:
            outputs[name] = torch.sigmoid(self.task_heads[name](shared))
        return outputs

    def expand_user_embedding(self, new_num_users, init_method="xavier"):
        old_num = self.user_embedding.num_embeddings
        if new_num_users <= old_num:
            return
        old_weight = self.user_embedding.weight.data
        self.user_embedding.num_embeddings = new_num_users
        new_weight = torch.zeros(new_num_users, self.user_embedding.embedding_dim)
        new_weight[:old_num] = old_weight
        if init_method == "xavier":
            init.xavier_uniform_(new_weight[old_num:])
        self.user_embedding.weight = nn.Parameter(new_weight)
        self.num_users = new_num_users

    def expand_video_embedding(self, new_num_videos, init_method="xavier"):
        old_num = self.video_embedding.num_embeddings
        if new_num_videos <= old_num:
            return
        old_weight = self.video_embedding.weight.data
        self.video_embedding.num_embeddings = new_num_videos
        new_weight = torch.zeros(new_num_videos, self.video_embedding.embedding_dim)
        new_weight[:old_num] = old_weight
        if init_method == "xavier":
            init.xavier_uniform_(new_weight[old_num:])
        self.video_embedding.weight = nn.Parameter(new_weight)
        self.num_videos = new_num_videos

    def save(self, path):
        torch.save(self.state_dict(), path)

    def load(self, path):
        self.load_state_dict(torch.load(path, map_location="cpu"))
