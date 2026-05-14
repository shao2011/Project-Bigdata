# fraud-detection-model Spark Streaming

This component reads enriched transactions from Kafka topic `txn-enrich`, runs
the exported `svm-rbf` ONNX fraud model, appends `pred_fraud`, and writes the
result to `txn-enrich-fraud`.

Start Kafka and the upstream enrichment pipeline first, then run:

```bash
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/fraud-detection-model
docker compose up --build
```

Default topics:

```text
input:  txn-enrich
output: txn-enrich-fraud
```

The default model mount is:

```text
/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/train-model-ML/output-dir/svm-rbf/model.onnx
```

Spark master UI:

```text
http://127.0.0.1:48080
```
