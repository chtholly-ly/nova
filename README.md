# Nova 短视频推荐系统

Nova 是一个短视频推荐系统项目，包含前端页面、Spring Boot 后端、Flink 实时召回作业、Python 模型服务以及增量训练 worker。项目主要围绕短视频内容浏览、用户互动、AI 交互和个性化推荐链路展开。

## 项目功能

项目功能分为五个模块：

```text
1. 用户管理模块
   - 用户注册
   - 用户登录
   - 修改个人信息

2. 用户互动模块
   - 点赞
   - 收藏
   - 评论
   - 关注关系
   - 私信
   - 消息通知

3. 视频管理模块
   - 精选视频展示
   - 推荐视频展示
   - 观看历史
   - 发布视频
   - 稍后观看
   - 浏览量统计
   - 视频分享
   - 视频搜索

4. AI 交互模块
   - 与 AI 进行对话/交互
   - 基于用户行为或视频内容提供智能响应

5. 视频推荐模块
   - 召回
   - 粗排
   - 精排
   - 重排
```

更详细的接口说明见 [FUNCTION_SUMMARY.md](FUNCTION_SUMMARY.md)。

## 推荐流程

推荐系统采用多阶段推荐架构：

```text
Flink 实时召回 -> MMoE 粗排 -> KuaiRand 精排 -> 多样性重排
```

召回阶段包括：

- 基于 Flink 的协同过滤召回：`flink-pearson-cf`
- 基于 Flink 的知识推荐召回：`flink-tag-recall`

排序阶段包括：

- 粗排：调用 MMoE 模型服务
- 精排：调用 KuaiRand 模型服务
- 重排：按分类和作者进行多样性控制

模型训练策略包括：

- 定期全量训练
- 用户行为触发的增量训练

更详细的推荐链路说明见 [RECOMMENDATION_FLOW_SUMMARY.md](RECOMMENDATION_FLOW_SUMMARY.md)。

## 技术栈

- 前端：Vite / 原生前端工程
- 后端：Spring Boot 3.3.5、Java 21、Maven
- 数据库：MySQL
- 缓存：Redis
- 搜索：Elasticsearch
- 对象存储：MinIO
- 实时计算：Apache Flink、Flink CDC
- 消息队列：Kafka
- 模型服务：Python HTTP 服务
- 推荐模型：MMoE、KuaiRand
- AI 服务：DeepSeek

## 目录结构

```text
nova
├── backend                 Spring Boot 后端服务
├── frontend                前端页面
├── models                  推荐模型、模型服务、训练 worker
├── flink-pearson-cf        Flink 协同过滤召回作业
├── flink-tag-recall        Flink 知识推荐召回作业
├── flink-train-trigger     Flink 增量训练任务触发作业
├── database                数据库相关文件
├── FUNCTION_SUMMARY.md     功能模块与接口总结
├── RECOMMENDATION_FLOW_SUMMARY.md
├── FLINK_REALTIME_RECALL.md
├── FLINK_RECALL_FLOW_DETAILS.md
└── STARTUP.md              启动说明
```

## 后端服务

后端服务位于 `backend` 目录，主要提供用户、视频、互动、搜索、推荐等接口。

主要接口入口：

```text
/api/auth              注册、登录
/api/users             用户信息、用户作品、观看历史
/api/videos            视频流、播放、点赞、收藏、评论、分享
/api/social            关注、私信
/api/search            视频搜索、AI 搜索
/api/recommendations   推荐相关接口
/api/uploads           视频上传、头像上传
```

构建后端：

```powershell
cd backend
mvn -DskipTests package
cd ..
```

启动后端：

```powershell
java -jar backend\target\short-video-platform-0.0.1-SNAPSHOT.jar
```

默认后端地址：

```text
http://localhost:8080
```

## 前端服务

前端服务位于 `frontend` 目录，根目录提供统一脚本。

启动前端：

```powershell
npm run dev
```

默认前端地址：

```text
http://localhost:5173
```

构建前端：

```powershell
npm run build
```

## 模型服务

模型服务位于 `models/model_service.py`，为后端推荐链路提供粗排和精排接口。

启动模型服务：

```powershell
python models\model_service.py --host 127.0.0.1 --port 18080
```

模型服务接口：

```text
GET  /health
POST /rank/mmoe
POST /rank/kuairand
POST /rank/pipeline
```

## 增量训练 Worker

增量训练 worker 位于 `models/train_worker.py`，用于消费 Flink 写入 Redis 的训练任务。

启动示例：

```powershell
python models\train_worker.py --redis-host 127.0.0.1 --redis-port 6379
```

任务队列：

```text
task:todo     待训练任务
task:done     已完成任务
```

## Flink 作业

项目包含三个 Flink 子模块：

```text
flink-pearson-cf      基于行为日志的协同过滤召回
flink-tag-recall      基于用户兴趣标签和视频知识特征的召回
flink-train-trigger   基于行为日志触发增量训练任务
```

各模块可单独打包：

```powershell
cd flink-pearson-cf
mvn -DskipTests package

cd ..\flink-tag-recall
mvn -DskipTests package

cd ..\flink-train-trigger
mvn -DskipTests package
```

具体提交参数见各模块下的 `README.md`。

## 运行环境

建议环境：

```text
Java 21
Maven
Node.js / npm
Python 3
MySQL
Redis
MinIO
Elasticsearch
Kafka
Flink
```

后端配置主要位于：

```text
backend/src/main/resources/application.yml
```

常用环境变量：

```text
DB_URL
DB_USERNAME
DB_PASSWORD
REDIS_HOST
REDIS_PORT
REDIS_PASSWORD
ES_ENABLED
ES_ENDPOINT
MODEL_SERVICE_ENABLED
MODEL_SERVICE_BASE_URL
DEEPSEEK_API_KEY
```

## 快速验证

后端健康检查：

```powershell
Invoke-WebRequest -Uri "http://localhost:8080/actuator/health" -UseBasicParsing
```

视频流接口：

```powershell
Invoke-WebRequest -Uri "http://localhost:8080/api/videos/feed?userId=1&scene=home" -UseBasicParsing
```

推荐视频流：

```powershell
Invoke-WebRequest -Uri "http://localhost:8080/api/videos/feed?userId=1&scene=recommend" -UseBasicParsing
```

模型服务健康检查：

```powershell
Invoke-WebRequest -Uri "http://localhost:18080/health" -UseBasicParsing
```

前端页面：

```text
http://localhost:5173
```

## 相关文档

- [FUNCTION_SUMMARY.md](FUNCTION_SUMMARY.md)：功能模块与接口总结
- [RECOMMENDATION_FLOW_SUMMARY.md](RECOMMENDATION_FLOW_SUMMARY.md)：推荐流程总结
- [FLINK_REALTIME_RECALL.md](FLINK_REALTIME_RECALL.md)：Flink 实时召回说明
- [FLINK_RECALL_FLOW_DETAILS.md](FLINK_RECALL_FLOW_DETAILS.md)：Flink 召回流程细节
- [STARTUP.md](STARTUP.md)：本地启动说明

