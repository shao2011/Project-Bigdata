# enrich-txn-new

This component splits row-level enrichment from Spark window feature generation.

Data flow:

```text
txn-clean -> row-enricher-python -> txn-self-based-enrich
txn-clean -> sender-window-spark -> window-sender-feats
txn-clean -> receiver-window-spark -> window-receiver-feats
```

The row enricher does not deduplicate. The Spark sender and receiver apps keep
watermark-based `txn_id` deduplication before window aggregation.

Run after Kafka and `clean-txn`:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn-new
docker compose up --build
```

Spark master UI:

```text
http://127.0.0.1:58080
```
