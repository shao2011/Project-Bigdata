# clean-txn Spark Streaming

This component reads transaction messages from Kafka with Spark Structured
Streaming, adds a placeholder validation field, and writes the result to another
Kafka topic.

## Docker

Start Kafka first. This creates the shared Docker network and the default input
and output topics:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers
./run_kafka.sh
```

Start the Spark master/worker cluster and submit the streaming job:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn
docker compose up --build
```

Published container ports are bound to `127.0.0.1` on the host. Spark master UI
is available at:

```text
http://127.0.0.1:18080
```

The Spark services use the official Docker image:

```text
spark:3.5.8-python3
```

The compose file sets `seccomp=unconfined` for Spark containers because this
host's Docker/seccomp combination blocks Java thread creation with the default
profile.

Spark runtime files are mounted under:

```text
/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/clean-txn/spark
```

The streaming checkpoint is mounted under:

```text
/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/clean-txn/checkpoints
```

Inside Docker, Spark connects to Kafka with:

```text
kafka-1:19092,kafka-2:19092,kafka-3:19092
```

From the host machine, producers can keep using:

```text
localhost:9092,localhost:9094,localhost:9096
```

Default topics:

```text
input:  txn-raw
output: txt-clean
```

The output message value is JSON. If the input value is a JSON object, the output
is that object plus:

```json
{"validation_status":"NOT_IMPLEMENTED"}
```

If the input value is not a JSON object, the output is:

```json
{"raw_value":"...","validation_status":"NOT_IMPLEMENTED"}
```
