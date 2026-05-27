# Nova Flink Train Trigger

This Flink job consumes backend behavior events from Kafka topic `nova_behavior_logs`.

Every 1-minute tumbling processing-time window, if new insert events are
observed, it writes one JSON task into Kafka and pushes the same task into
Redis:

```text
nova_train_tasks
```

```text
task:todo
```

The Python worker in `models/train_worker.py` consumes `task:todo`, runs MMoE
incremental fine-tuning, and pushes the result into:

```text
task:done
```

## Build

```powershell
cd flink-train-trigger
mvn -DskipTests package
cd ..
```

## Run

Use `kafka-startup-mode latest` for normal online usage so old rows are not counted.

### Flink Web UI Fields

Entry Class:

```text
com.example.nova.flink.train.TrainingTaskTriggerJob
```

Parallelism:

```text
1
```

Program Arguments:

```text
--kafka-bootstrap node1.itcast.cn:9092 --behavior-topic nova_behavior_logs --kafka-group-id nova-train-trigger --kafka-startup-mode latest --kafka-topic nova_train_tasks --kafka-acks 1 --kafka-linger-ms 0 --redis-host 192.168.88.1 --redis-port 6379 --window-minutes 1 --task-todo-key task:todo --models mmoe --checkpoint-ms 10000 --parallelism 1
```

```powershell
flink run `
  -c com.example.nova.flink.train.TrainingTaskTriggerJob `
  flink-train-trigger\target\flink-train-trigger-0.0.1-SNAPSHOT.jar `
  --kafka-bootstrap 127.0.0.1:9092 `
  --behavior-topic nova_behavior_logs `
  --kafka-group-id nova-train-trigger `
  --kafka-startup-mode latest `
  --kafka-topic nova_train_tasks `
  --redis-host 127.0.0.1 `
  --redis-port 6379 `
  --window-minutes 1
```

## Start Training Worker

```powershell
python models\train_worker.py --redis-host 192.168.88.1 --redis-port 6379 --epochs 2 --mmoe-batch-size 16 --demo-min-rows 20 --demo-max-rows 30
```

## Redis Keys

```text
task:todo
task:done
task:failed
task:last:todo
task:last:done
```

## Kafka Topics

```text
nova_behavior_logs
nova_train_tasks
```
