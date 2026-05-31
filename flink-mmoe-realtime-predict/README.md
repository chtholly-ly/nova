# Flink MMoE Realtime Predict Job

实时预测链路：

```text
真实交互
  -> 后端写 behavior_logs
  -> 后端发送 Kafka: nova_mmoe_predict_requests
     只携带 MMoE 数据集真实 user_id: mmoeUserId
     以及 MMoE 数据集真实物品 id: mmoePids
  -> Flink 消费 mmoeUserId + mmoePids
  -> Flink 从 MySQL mmoe_interactions_1000 按 pid 补齐 MMoE 物品特征
  -> Flink 构造 MMoE 预测样本
  -> Flink 调用 Python MMoE 模型服务 /predict/mmoe 打分
  -> Flink 写 Kafka: nova_mmoe_predict_scores
  -> Flink 写 Redis: mmoe:predict:user:{userId}
```

`triggerUserId` / `triggerVideoId` 是业务系统 id，只用于追踪触发来源，不参与 MMoE 预测样本构造。

## Entry Class

```text
com.example.nova.flink.mmoe.MmoeRealtimePredictJob
```

## Topics

```bash
bash sql/kafka-topics.sh node1.itcast.cn:9092
```

## Package

```bash
mvn -DskipTests package
```

## Run Arguments

```bash
--kafka-bootstrap node1.itcast.cn:9092 \
--request-topic nova_mmoe_predict_requests \
--score-topic nova_mmoe_predict_scores \
--kafka-group-id nova-mmoe-realtime-predict \
--kafka-startup-mode latest \
--mysql-host 192.168.88.1 \
--mysql-port 3306 \
--mysql-database flink-video \
--mysql-user flink_cdc \
--mysql-password flink_cdc_123 \
--mysql-feature-table mmoe_interactions_1000 \
--model-score-url http://192.168.88.1:18080/predict/mmoe \
--redis-host 192.168.88.1 \
--redis-port 6379 \
--redis-key-prefix mmoe:predict:user: \
--parallelism 1
```

模型服务先启动：

```bash
python models/model_service.py --host 0.0.0.0 --port 18080
```
