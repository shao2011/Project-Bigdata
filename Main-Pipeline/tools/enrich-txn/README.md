# enrich-txn Spark Streaming

This component reads cleaned transaction messages from Kafka topic `txn-clean`,
adds fraud-model enrichment features, and writes Spark-window feature streams.

Start Kafka first:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers
./run_kafka.sh
```

Start `clean-txn`, then start this component:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn
docker compose up --build
```

Spark master UI:

```text
http://127.0.0.1:28080
```

Default topics:

```text
input:                    txn-clean
row-level output:         txn-self-based-enrich
sender window features:   window-sender-feats
receiver window features: window-receiver-feats
```

The default `docker-compose.yml` runs `src/enrich_consumer_window.py` and writes:

```text
row-level output:          txn-self-based-enrich
sender window features:    window-sender-feats
receiver window features:  window-receiver-feats
```

The window feature topics are delayed until Spark watermarks close each window.
They are feature-table outputs, not exact per-transaction joins.

The window variant uses `simu_event_time` from `txn-clean` as the Spark event
time column. The cleaner preserves this field from `txn-raw`, so input rows
should include `simu_event_time` before they are sent to Kafka.

## foreachBatch Variant

The old exact previous-step implementation is still available in
`docker-compose.forEachBatch.yml`. It runs `src/enrich_consumer.py`, writes to
`txn-enriched`, and uses append-only Parquet history for exact joins.

```bash
docker compose -f docker-compose.forEachBatch.yml up --build
```

State and checkpoints are mounted under:

```text
/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/enrich-txn
```

The history store is append-only Parquet. It is used by `foreachBatch` to compute
exact previous-step features for windows `1h`, `6h`, and `24h`, using:

```text
current_step - N <= history.step <= current_step - 1
```
