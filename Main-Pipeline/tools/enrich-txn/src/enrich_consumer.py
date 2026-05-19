#!/usr/bin/env python3

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    floor,
    from_json,
    lit,
    struct,
    sum as spark_sum,
    to_json,
    trim,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_INPUT_TOPIC = "txn-clean"
DEFAULT_OUTPUT_TOPIC = "txn-enriched"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/enrich-txn"
DEFAULT_HISTORY_LOCATION = "/opt/spark/state/enrich-txn/history"

HISTORY_WINDOWS = (1, 6, 24)
MAX_HISTORY_WINDOW = max(HISTORY_WINDOWS)
REQUIRED_FIELDS = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]
OPTIONAL_FIELDS = [
    "txn_id",
    "simu_event_time",
    "producer_send_time",
    "raw_value",
    "invalid",
]
TRANSACTION_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS
TRANSACTION_TYPES = {
    "is_debit": "DEBIT",
    "is_cashin": "CASH_IN",
    "is_cashout": "CASH_OUT",
    "is_transfer": "TRANSFER",
    "is_payment": "PAYMENT",
}
SOURCE_COLUMNS = ["source_topic", "source_partition", "source_offset"]

TRANSACTION_SCHEMA = StructType(
    [StructField(field, StringType()) for field in TRANSACTION_FIELDS]
)
HISTORY_SCHEMA = StructType(
    [
        StructField("source_topic", StringType()),
        StructField("source_partition", IntegerType()),
        StructField("source_offset", LongType()),
        StructField("step_int", IntegerType()),
        StructField("txn_type", StringType()),
        StructField("amount_double", DoubleType()),
        StructField("nameOrig", StringType()),
        StructField("nameDest", StringType()),
        StructField("processed_batch_id", LongType()),
    ]
)


def parse_args() -> argparse.Namespace:
    """Parse runtime configuration for the Kafka-to-Kafka enrichment stream."""
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming transaction enrichment component."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--history_location", default=DEFAULT_HISTORY_LOCATION)
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def read_clean_transactions(
    spark: SparkSession,
    bootstrap_servers: str,
    input_topic: str,
    from_beginning: bool,
) -> DataFrame:
    """Read cleaned Kafka messages and expose typed helper columns.

    The original cleaned message fields stay as strings so the output can preserve
    the upstream payload. Numeric helper columns such as step_int and
    amount_double are only used for feature calculations.
    """
    starting_offsets = "earliest" if from_beginning else "latest"

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", input_topic)
        .option("startingOffsets", starting_offsets)
        .load()
    )

    parsed = kafka_stream.select(
        col("key").cast("string").alias("key"),
        # Kafka metadata uniquely identifies an input record. We keep it so the
        # history joins can safely join features back to the exact current row.
        col("topic").alias("source_topic"),
        col("partition").alias("source_partition"),
        col("offset").alias("source_offset"),
        col("value").cast("string").alias("value_raw"),
        from_json(col("value").cast("string"), TRANSACTION_SCHEMA).alias("txn"),
    )

    return parsed.select(
        "key",
        *SOURCE_COLUMNS,
        "value_raw",
        "txn",
        *[col(f"txn.{field}").alias(field) for field in TRANSACTION_FIELDS],
        trim(col("txn.step")).cast("int").alias("step_int"),
        trim(col("txn.amount")).cast("double").alias("amount_double"),
        trim(col("txn.type")).alias("txn_type"),
    )


def add_row_features(batch_df: DataFrame) -> DataFrame:
    """Add per-transaction features that do not require previous rows."""
    zero_based_step = col("step_int") - lit(1)
    orig_prefix = trim(col("nameOrig")).substr(1, 1)
    dest_prefix = trim(col("nameDest")).substr(1, 1)

    enriched = batch_df
    for feature_name, txn_type in TRANSACTION_TYPES.items():
        # One-hot transaction type columns expected by the downstream ML model.
        enriched = enriched.withColumn(
            feature_name,
            when(col("txn_type") == lit(txn_type), lit(1)).otherwise(lit(0)),
        )

    return (
        enriched.withColumn("hour", zero_based_step % lit(24))
        .withColumn("day", floor(zero_based_step / lit(24)) + lit(1))
        .withColumn(
            "is_night",
            when((col("hour") >= lit(22)) | (col("hour") < lit(6)), lit(1)).otherwise(
                lit(0)
            ),
        )
        .withColumn(
            "orig_is_customer",
            when(orig_prefix == lit("C"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "dest_is_customer",
            when(dest_prefix == lit("C"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "dest_is_merchant",
            when(dest_prefix == lit("M"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "txn_direction",
            when((orig_prefix == lit("C")) & (dest_prefix == lit("C")), lit("CC"))
            .when((orig_prefix == lit("C")) & (dest_prefix == lit("M")), lit("CM"))
            .when((orig_prefix == lit("M")) & (dest_prefix == lit("C")), lit("MC"))
            .when((orig_prefix == lit("M")) & (dest_prefix == lit("M")), lit("MM"))
            .otherwise(lit("UNKNOWN")),
        )
    )


def empty_history_df(spark: SparkSession) -> DataFrame:
    """Return an empty history table with the same schema as persisted history."""
    return spark.createDataFrame([], HISTORY_SCHEMA)


def read_history(spark: SparkSession, history_location: str) -> DataFrame:
    """Load previously processed transactions from the append-only history store."""
    history_path = Path(history_location)
    if not history_path.exists() or not any(history_path.rglob("*.parquet")):
        return empty_history_df(spark)

    return (
        spark.read.schema(HISTORY_SCHEMA)
        .parquet(history_location)
        # A restarted query can reprocess a Kafka offset. Deduplicate by the
        # original Kafka coordinates before using rows as history.
        .dropDuplicates(SOURCE_COLUMNS)
    )


def history_rows_from_batch(batch_df: DataFrame, batch_id: int) -> DataFrame:
    """Project the current micro-batch into the compact history-row schema."""
    return (
        batch_df.filter( # chỉ giữ các row có đủ 4 field này
            col("step_int").isNotNull()
            & col("amount_double").isNotNull()
            & col("nameOrig").isNotNull()
            & col("nameDest").isNotNull()
        )
        .select(
            *SOURCE_COLUMNS,
            "step_int",
            "txn_type",
            "amount_double",
            "nameOrig",
            "nameDest",
            lit(batch_id).cast("long").alias("processed_batch_id"),
        )
        .dropDuplicates(SOURCE_COLUMNS)
    )


def add_sender_history_features(
    current_df: DataFrame, history_df: DataFrame
) -> DataFrame:
    """Compute exact previous-step sender features for each current row.

    For a current row at step S, each N-hour feature only uses rows where
    S - N <= history.step <= S - 1 and history.nameOrig == current.nameOrig.
    The wider 24-step join is reused for all requested windows.
    """
    current = current_df.filter(
        col("step_int").isNotNull() & col("nameOrig").isNotNull()
    ).select(*SOURCE_COLUMNS, "step_int", "nameOrig")

    # Join once with the largest window, then derive 1h/6h/24h aggregations with
    # conditional expressions. This avoids three separate history joins.
    joined = current.alias("c").join(
        history_df.alias("h"),
        (col("c.nameOrig") == col("h.nameOrig"))
        & (col("h.step_int") >= col("c.step_int") - lit(MAX_HISTORY_WINDOW))
        & (col("h.step_int") <= col("c.step_int") - lit(1)),
        "left",
    )

    aggregations = []
    for window_size in HISTORY_WINDOWS:
        in_window = (col("h.step_int") >= col("c.step_int") - lit(window_size)) & (
            col("h.step_int") <= col("c.step_int") - lit(1)
        )
        aggregations.extend(
            [
                count(when(in_window, lit(1))).alias(
                    f"orig_txn_count_{window_size}h"
                ),
                spark_sum(when(in_window, col("h.amount_double")).otherwise(lit(0.0))).alias(
                    f"orig_amount_sum_{window_size}h"
                ),
                countDistinct(when(in_window, col("h.nameDest"))).alias(
                    f"orig_unique_dests_{window_size}h"
                ),
                count(
                    when(in_window & (col("h.txn_type") == lit("TRANSFER")), lit(1))
                ).alias(f"orig_transfer_count_{window_size}h"),
                count(
                    when(in_window & (col("h.txn_type") == lit("CASH_OUT")), lit(1))
                ).alias(f"orig_cashout_count_{window_size}h"),
            ]
        )

    return joined.groupBy(*[col(f"c.{name}") for name in SOURCE_COLUMNS]).agg(
        *aggregations
    )


def add_receiver_history_features(
    current_df: DataFrame, history_df: DataFrame
) -> DataFrame:
    """Compute exact previous-step receiver features for each current row."""
    current = current_df.filter(
        col("step_int").isNotNull() & col("nameDest").isNotNull()
    ).select(*SOURCE_COLUMNS, "step_int", "nameDest")

    # Same pattern as sender features, but keyed by nameDest and aggregating
    # received transactions and unique origins.
    joined = current.alias("c").join(
        history_df.alias("h"),
        (col("c.nameDest") == col("h.nameDest"))
        & (col("h.step_int") >= col("c.step_int") - lit(MAX_HISTORY_WINDOW))
        & (col("h.step_int") <= col("c.step_int") - lit(1)),
        "left",
    )

    aggregations = []
    for window_size in HISTORY_WINDOWS:
        in_window = (col("h.step_int") >= col("c.step_int") - lit(window_size)) & (
            col("h.step_int") <= col("c.step_int") - lit(1)
        )
        aggregations.extend(
            [
                count(when(in_window, lit(1))).alias(
                    f"dest_received_count_{window_size}h"
                ),
                spark_sum(when(in_window, col("h.amount_double")).otherwise(lit(0.0))).alias(
                    f"dest_received_amount_sum_{window_size}h"
                ),
                countDistinct(when(in_window, col("h.nameOrig"))).alias(
                    f"dest_unique_origins_{window_size}h"
                ),
            ]
        )

    return joined.groupBy(*[col(f"c.{name}") for name in SOURCE_COLUMNS]).agg(
        *aggregations
    )


def with_zero_filled_history_features(enriched: DataFrame) -> DataFrame:
    """Replace null history metrics with zero for rows with no prior history."""
    output = enriched
    for window_size in HISTORY_WINDOWS:
        sender_int_features = [
            f"orig_txn_count_{window_size}h",
            f"orig_unique_dests_{window_size}h",
            f"orig_transfer_count_{window_size}h",
            f"orig_cashout_count_{window_size}h",
        ]
        receiver_int_features = [
            f"dest_received_count_{window_size}h",
            f"dest_unique_origins_{window_size}h",
        ]
        float_features = [
            f"orig_amount_sum_{window_size}h",
            f"dest_received_amount_sum_{window_size}h",
        ]

        for feature in sender_int_features + receiver_int_features:
            output = output.withColumn(
                feature, when(col(feature).isNull(), lit(0)).otherwise(col(feature))
            )
        for feature in float_features:
            output = output.withColumn(
                feature,
                when(col(feature).isNull(), lit(0.0)).otherwise(col(feature)),
            )

    return output


def enrich_batch(batch_df: DataFrame, history_df: DataFrame) -> DataFrame:
    """Build all enrichment features for one micro-batch."""
    row_enriched = add_row_features(batch_df)
    sender_features = add_sender_history_features(row_enriched, history_df)
    receiver_features = add_receiver_history_features(row_enriched, history_df)

    # SOURCE_COLUMNS are the row identity from Kafka; joining on them attaches
    # aggregate features back to the same transaction, not just a similar key.
    enriched = (
        row_enriched.join(sender_features, SOURCE_COLUMNS, "left")
        .join(receiver_features, SOURCE_COLUMNS, "left")
    )

    return with_zero_filled_history_features(enriched)


def output_value_columns() -> list[str]:
    """Return the ordered list of fields written into the output JSON value."""
    row_feature_columns = [
        *TRANSACTION_TYPES.keys(),
        "hour",
        "day",
        "is_night",
        "orig_is_customer",
        "dest_is_customer",
        "dest_is_merchant",
        "txn_direction",
    ]
    history_columns: list[str] = []
    for window_size in HISTORY_WINDOWS:
        history_columns.extend(
            [
                f"orig_txn_count_{window_size}h",
                f"orig_amount_sum_{window_size}h",
                f"orig_unique_dests_{window_size}h",
                f"orig_transfer_count_{window_size}h",
                f"orig_cashout_count_{window_size}h",
                f"dest_received_count_{window_size}h",
                f"dest_received_amount_sum_{window_size}h",
                f"dest_unique_origins_{window_size}h",
            ]
        )

    return [*TRANSACTION_FIELDS, *row_feature_columns, *history_columns]


def write_batch_to_kafka(
    enriched_df: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
) -> None:
    """Write one enriched micro-batch to the output Kafka topic."""
    value_columns = [col(name) for name in output_value_columns()]
    kafka_output = enriched_df.select(
        col("key").cast("string").alias("key"),
        to_json(struct(*value_columns), {"ignoreNullFields": "true"}).alias("value"),
    )

    (
        kafka_output.write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .save()
    )


def process_batch(
    batch_df: DataFrame,
    batch_id: int,

    bootstrap_servers: str,
    output_topic: str,
    history_location: str,
) -> None:
    """Enrich, write, and persist history for one Structured Streaming batch.

    foreachBatch lets this streaming job use normal batch joins. The combined
    history includes both already persisted rows and earlier-step rows from the
    current micro-batch, so rows at later steps can see rows from earlier steps
    in the same batch.
    """
    if batch_df.rdd.isEmpty():
        return

    batch_df = batch_df.dropDuplicates(SOURCE_COLUMNS).cache()
    spark = batch_df.sparkSession
    current_history_rows = history_rows_from_batch(batch_df, batch_id).cache()
    existing_history = read_history(spark, history_location)
    combined_history = (
        existing_history.unionByName(
            current_history_rows.select(*existing_history.columns),
            allowMissingColumns=True,
        )
        # This keeps reprocessed Kafka offsets from double-counting in features.
        .dropDuplicates(SOURCE_COLUMNS)
        .cache()
    )

    try:
        enriched = enrich_batch(batch_df, combined_history)
        write_batch_to_kafka(enriched, bootstrap_servers, output_topic)

        (
            # Append-only history is simple and restart-friendly. It can be
            # compacted later if the stored rows grow too large.
            current_history_rows.write.mode("append")
            .partitionBy("step_int")
            .parquet(history_location)
        )
    finally:
        batch_df.unpersist()
        current_history_rows.unpersist()
        combined_history.unpersist()


def start_stream(args: argparse.Namespace) -> None:
    """Create SparkSession and start the Kafka stream using foreachBatch."""
    spark = (
        SparkSession.builder.appName("enrich-txn-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stream = read_clean_transactions(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
    )

    query = (
        stream.writeStream.foreachBatch(
            lambda batch_df, batch_id: process_batch(
                batch_df=batch_df,
                batch_id=batch_id,
                bootstrap_servers=args.bootstrap_servers,
                output_topic=args.output_topic,
                history_location=args.history_location,
            )
        )
        .option("checkpointLocation", args.checkpoint_location)
        .start()
    )

    query.awaitTermination()


def main() -> None:
    """Program entrypoint used by spark-submit."""
    start_stream(parse_args())


if __name__ == "__main__":
    main()
