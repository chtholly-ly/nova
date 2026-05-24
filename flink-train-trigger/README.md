# Nova Flink Train Trigger

This Flink job listens to MySQL CDC changes from `behavior_logs`.

When 30 new insert events are observed, it writes one JSON task into Kafka and
pushes the same task into Redis:

```text
nova_train_tasks
```

```text
task:todo
```

The Python worker in `models/train_worker.py` consumes `task:todo`, simulates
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

Use `startup-mode latest` for normal online usage so old rows are not counted.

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
--mysql-host 192.168.88.1 --mysql-port 3306 --mysql-user flink_cdc --mysql-password flink_cdc_123 --mysql-database flink-video --behavior-table behavior_logs --redis-host 192.168.88.1 --redis-port 6379 --kafka-bootstrap node1.itcast.cn:9092 --kafka-topic nova_train_tasks --kafka-acks 1 --kafka-linger-ms 0 --batch-size 30 --startup-mode latest --task-todo-key task:todo --models mmoe,kuairand --checkpoint-ms 10000 --parallelism 1
```

```powershell
flink run `
  -c com.example.nova.flink.train.TrainingTaskTriggerJob `
  flink-train-trigger\target\flink-train-trigger-0.0.1-SNAPSHOT.jar `
  --mysql-host 127.0.0.1 `
  --mysql-port 3306 `
  --mysql-database flink-video `
  --mysql-user <user> `
  --mysql-password <password> `
  --behavior-table behavior_logs `
  --redis-host 127.0.0.1 `
  --redis-port 6379 `
  --kafka-bootstrap 127.0.0.1:9092 `
  --kafka-topic nova_train_tasks `
  --batch-size 30 `
  --startup-mode latest
```

## Start Simulated Training Worker

```powershell
python models\train_worker.py --redis-host 192.168.88.1 --redis-port 6379 --epochs 2 --steps-per-epoch 5
```

For a faster local demo:

```powershell
python models\train_worker.py --simulate-seconds 12 --min-line-seconds 0.4
```

## Redis Keys

```text
task:todo
task:done
task:failed
task:last:todo
task:last:done
nova_train_tasks
```
