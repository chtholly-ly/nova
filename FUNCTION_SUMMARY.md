# 项目功能总结

本文档按项目当前功能划分模块，并列出主要后端接口。

## 1. 用户管理模块

主要功能：

- 用户注册
- 用户登录
- 修改个人信息

主要接口：

```text
POST /api/auth/register        用户注册
POST /api/auth/login           用户登录
GET  /api/users/me             获取当前用户信息
GET  /api/users/{userId}/profile
PUT  /api/users/{userId}/profile
```

## 2. 用户互动模块

主要功能：

- 点赞
- 收藏
- 评论
- 关注关系
- 私信
- 消息通知

主要接口：

```text
POST /api/videos/{videoId}/like
POST /api/videos/{videoId}/collect
GET  /api/videos/{videoId}/comments
POST /api/videos/{videoId}/comments
POST /api/videos/comments/{commentId}/like

POST /api/social/follow/{userId}
GET  /api/social/messages
GET  /api/social/messages/{userId}
POST /api/social/messages/{userId}
```

说明：消息通知主要体现在私信会话和未读状态中。

## 3. 视频管理模块

主要功能：

- 精选视频展示
- 推荐视频展示
- 观看历史
- 发布视频
- 稍后观看
- 浏览量统计
- 视频分享
- 视频搜索

主要接口：

```text
GET    /api/videos/feed
GET    /api/videos/{videoId}/playback
POST   /api/videos/{videoId}/view
POST   /api/videos/{videoId}/history
DELETE /api/videos/{videoId}/history
DELETE /api/users/{userId}/history
POST   /api/videos/{videoId}/later
POST   /api/videos/{videoId}/share
POST   /api/uploads/video
GET    /api/users/{userId}/works
GET    /api/search
```

## 4. AI 交互模块

主要功能：

- 与 AI 进行对话/交互
- 基于用户行为或视频内容提供智能响应

主要接口：

```text
GET  /api/search/ai
POST /api/search/ai
```

## 5. 视频推荐模块

主要功能：

- 召回
- 粗排
- 精排
- 重排

主要接口与服务：

```text
GET  /api/videos/feed?scene=recommend

POST /rank/mmoe
POST /rank/kuairand
POST /rank/pipeline
```

推荐链路相关组件：

```text
flink-pearson-cf      基于 Flink 的协同过滤召回
flink-tag-recall      基于 Flink 的知识推荐召回
models/model_service.py
models/train_worker.py
```

