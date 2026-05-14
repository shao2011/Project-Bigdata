# concat-enrich-feats Spark Streaming

This component joins the delayed Spark-window feature-table topics back onto the
row-level transaction topic.

Inputs:

```text
txn-self-based-enrich
window-sender-feats
window-receiver-feats
```

Output:

```text
txn-enrich
```

The join keys are:

```text
sender features:   nameOrig + event_time == window_end
receiver features: nameDest + event_time == window_end
```

The component joins `1h`, `6h`, and `24h` sender and receiver features. Because
the feature topics are emitted only after Spark watermarks close their windows,
the final joined rows are delayed too.

Run after Kafka, `clean-txn`, and the Spark-window variant of `enrich-txn`:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
docker compose up --build
```

Spark master UI:

```text
http://127.0.0.1:38080
```

Consume the final output from the host:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn
python print_kafka_topic.py \
  --bootstrap_servers localhost:9092,localhost:9094,localhost:9096 \
  --topic txn-enrich \
  --from_beginning
```

State and checkpoints are mounted under:

```text
/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/concat-enrich-feats
```
