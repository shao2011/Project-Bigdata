#!/usr/bin/env python3

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    current_timestamp,
    from_json,
    lit,
    row_number,
    struct,
    to_json,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_ROWS_TOPIC = "txn-self-based-enrich"
DEFAULT_SENDER_FEATURES_TOPIC = "window-sender-feats"
DEFAULT_RECEIVER_FEATURES_TOPIC = "window-receiver-feats"
DEFAULT_OUTPUT_TOPIC = "txn-enrich"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/concat-enrich-feats/delta-foreachBatch"
DEFAULT_STATE_LOCATION = "/opt/spark/state/concat-enrich-feats"
DEFAULT_TRIGGER_INTERVAL = "2 seconds"
DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER = 2000
DEFAULT_WINDOW_FEATS_MAX_OFFSETS_PER_TRIGGER = 1000
DEFAULT_PENDING_DELAY_BATCHES = 1

WINDOW_SUFFIXES = ("1h", "6h", "24h")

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
ROW_FEATURE_FIELDS = [
    "is_debit",
    "is_cashin",
    "is_cashout",
    "is_transfer",
    "is_payment",
    "hour",
    "day",
    "is_night",
    "orig_is_customer",
    "dest_is_customer",
    "dest_is_merchant",
    "txn_direction",
]
ROW_OUTPUT_FIELDS = [
    *REQUIRED_FIELDS,
    *OPTIONAL_FIELDS,
    "event_time",
    *ROW_FEATURE_FIELDS,
]

SENDER_METRICS = (
    "orig_txn_count",
    "orig_amount_sum",
    "orig_unique_dests",
    "orig_transfer_count",
    "orig_cashout_count",
)
RECEIVER_METRICS = (
    "dest_received_count",
    "dest_received_amount_sum",
    "dest_unique_origins",
)
SENDER_FEATURE_FIELDS = [
    f"{metric}_{suffix}" for suffix in WINDOW_SUFFIXES for metric in SENDER_METRICS
]
RECEIVER_FEATURE_FIELDS = [
    f"{metric}_{suffix}"
    for suffix in WINDOW_SUFFIXES
    for metric in RECEIVER_METRICS
]


def _row_field_type(field: str):
    if field == "event_time":
        return TimestampType()
    if field in ROW_FEATURE_FIELDS and field != "txn_direction":
        return IntegerType()
    return StringType()


def _feature_field_type(field: str):
    return DoubleType() if "amount_sum" in field else LongType()


ROW_SCHEMA = StructType(
    [
        *[StructField(field, StringType()) for field in REQUIRED_FIELDS],
        *[StructField(field, StringType()) for field in OPTIONAL_FIELDS],
        StructField("event_time", TimestampType()),
        *[
            StructField(field, IntegerType())
            for field in ROW_FEATURE_FIELDS
            if field != "txn_direction"
        ],
        StructField("txn_direction", StringType()),
    ]
)

SENDER_SCHEMA = StructType(
    [
        StructField("feature_type", StringType()),
        StructField("window_size", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("nameOrig", StringType()),
        *[
            StructField(field, _feature_field_type(field))
            for field in SENDER_FEATURE_FIELDS
        ],
        StructField("update_at", TimestampType()),
    ]
)

RECEIVER_SCHEMA = StructType(
    [
        StructField("feature_type", StringType()),
        StructField("window_size", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("nameDest", StringType()),
        *[
            StructField(field, _feature_field_type(field))
            for field in RECEIVER_FEATURE_FIELDS
        ],
        StructField("update_at", TimestampType()),
    ]
)

SENDER_STATE_SCHEMA = StructType(
    [
        StructField("entity", StringType()),
        StructField("window_end", TimestampType()),
        StructField("window_size", StringType()),
        StructField("update_at", TimestampType()),
        *[
            StructField(field, _feature_field_type(field))
            for field in SENDER_FEATURE_FIELDS
        ],
    ]
)

RECEIVER_STATE_SCHEMA = StructType(
    [
        StructField("entity", StringType()),
        StructField("window_end", TimestampType()),
        StructField("window_size", StringType()),
        StructField("update_at", TimestampType()),
        *[
            StructField(field, _feature_field_type(field))
            for field in RECEIVER_FEATURE_FIELDS
        ],
    ]
)

PENDING_TXN_SCHEMA = StructType(
    [
        StructField("pending_key", StringType()),
        StructField("first_seen_batch_id", LongType()),
        StructField("first_seen_at", TimestampType()),
        StructField("key", StringType()),
        *[StructField(field, _row_field_type(field)) for field in ROW_OUTPUT_FIELDS],
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Enrich transactions with compacted Delta feature state in foreachBatch."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--rows_topic", default=DEFAULT_ROWS_TOPIC)
    parser.add_argument("--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC)
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--state_location", default=DEFAULT_STATE_LOCATION)
    parser.add_argument("--trigger_interval", default=DEFAULT_TRIGGER_INTERVAL)
    parser.add_argument(
        "--txn_max_offsets_per_trigger",
        type=int,
        default=DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER,
    )
    parser.add_argument(
        "--window_feats_max_offsets_per_trigger",
        type=int,
        default=DEFAULT_WINDOW_FEATS_MAX_OFFSETS_PER_TRIGGER,
    )
    parser.add_argument(
        "--pending_delay_batches",
        type=int,
        default=DEFAULT_PENDING_DELAY_BATCHES,
        help="Number of foreachBatch micro-batches to hold txns before emitting.",
    )
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    # Kept for compatibility with the previous chained implementation.
    parser.add_argument("--sender_enriched_topic", default=None)
    return parser.parse_args()


def _null_row_columns() -> list:
    return [lit(None).cast(_row_field_type(field)).alias(field) for field in ROW_OUTPUT_FIELDS]


def _null_sender_feature_columns() -> list:
    return [
        lit(None).cast(_feature_field_type(field)).alias(field)
        for field in SENDER_FEATURE_FIELDS
    ]


def _null_receiver_feature_columns() -> list:
    return [
        lit(None).cast(_feature_field_type(field)).alias(field)
        for field in RECEIVER_FEATURE_FIELDS
    ]


def _zero_if_missing(feature_name: str):
    zero = lit(0.0) if "amount_sum" in feature_name else lit(0)
    return coalesce(col(feature_name), zero).alias(feature_name)


def _delta_table_ref(path: str) -> str:
    escaped = path.replace("`", "``")
    return f"delta.`{escaped}`"


def _has_delta_log(path: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log"))


def ensure_delta_table(spark: SparkSession, path: str, schema: StructType) -> None:
    if _has_delta_log(path):
        return
    os.makedirs(path, exist_ok=True)
    spark.createDataFrame([], schema).write.format("delta").mode("overwrite").save(path)


def read_kafka_json_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    schema: StructType,
    from_beginning: bool,
    max_offsets_per_trigger: int | None,
) -> DataFrame:
    starting_offsets = "earliest" if from_beginning else "latest"
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
    )
    if max_offsets_per_trigger is not None:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))

    return (
        reader.load()
        .select(
            col("key").cast("string").alias("key"),
            col("partition").cast("int").alias("source_partition"),
            col("offset").cast("long").alias("source_offset"),
            col("timestamp").alias("kafka_timestamp"),
            from_json(col("value").cast("string"), schema).alias("payload"),
        )
        .select(
            "key",
            "source_partition",
            "source_offset",
            "kafka_timestamp",
            "payload.*",
        )
    )


def prepare_txn_events(rows: DataFrame) -> DataFrame:
    return rows.select(
        lit("txn").alias("record_type"),
        col("key"),
        col("source_partition"),
        col("source_offset"),
        col("kafka_timestamp"),
        *[col(field) for field in ROW_OUTPUT_FIELDS],
        lit(None).cast("string").alias("entity"),
        lit(None).cast("timestamp").alias("window_end"),
        lit(None).cast("string").alias("window_size"),
        lit(None).cast("timestamp").alias("update_at"),
        *_null_sender_feature_columns(),
        *_null_receiver_feature_columns(),
    )


def prepare_sender_feature_events(sender_features: DataFrame) -> DataFrame:
    return sender_features.select(
        lit("sender_feature").alias("record_type"),
        col("key"),
        col("source_partition"),
        col("source_offset"),
        col("kafka_timestamp"),
        *_null_row_columns(),
        col("nameOrig").alias("entity"),
        col("window_end"),
        col("window_size"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("update_at"),
        *[col(field) for field in SENDER_FEATURE_FIELDS],
        *_null_receiver_feature_columns(),
    )


def prepare_receiver_feature_events(receiver_features: DataFrame) -> DataFrame:
    return receiver_features.select(
        lit("receiver_feature").alias("record_type"),
        col("key"),
        col("source_partition"),
        col("source_offset"),
        col("kafka_timestamp"),
        *_null_row_columns(),
        col("nameDest").alias("entity"),
        col("window_end"),
        col("window_size"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("update_at"),
        *_null_sender_feature_columns(),
        *[col(field) for field in RECEIVER_FEATURE_FIELDS],
    )


def build_event_stream(
    rows: DataFrame,
    sender_features: DataFrame,
    receiver_features: DataFrame,
) -> DataFrame:
    return (
        prepare_txn_events(rows)
        .unionByName(prepare_sender_feature_events(sender_features))
        .unionByName(prepare_receiver_feature_events(receiver_features))
    )


class DeltaFeatureJoinProcessor:
    def __init__(
        self,
        spark: SparkSession,
        bootstrap_servers: str,
        output_topic: str,
        state_location: str,
        pending_delay_batches: int,
    ) -> None:
        self.spark = spark
        self.bootstrap_servers = bootstrap_servers
        self.output_topic = output_topic
        self.state_location = state_location.rstrip("/")
        self.pending_delay_batches = max(0, pending_delay_batches)
        self.sender_state_path = f"{self.state_location}/sender_features"
        self.receiver_state_path = f"{self.state_location}/receiver_features"
        self.pending_txn_path = f"{self.state_location}/pending_txns"

    def ensure_state_tables(self) -> None:
        ensure_delta_table(self.spark, self.sender_state_path, SENDER_STATE_SCHEMA)
        ensure_delta_table(self.spark, self.receiver_state_path, RECEIVER_STATE_SCHEMA)
        ensure_delta_table(self.spark, self.pending_txn_path, PENDING_TXN_SCHEMA)

    def compact_feature_updates(
        self,
        batch_df: DataFrame,
        record_type: str,
        feature_fields: list[str],
    ) -> DataFrame:
        updates = (
            batch_df.filter(col("record_type") == lit(record_type))
            .filter(col("entity").isNotNull())
            .filter(col("window_end").isNotNull())
            .filter(col("window_size").isin(*WINDOW_SUFFIXES))
            .select(
                "entity",
                "window_end",
                "window_size",
                "update_at",
                "kafka_timestamp",
                "source_partition",
                "source_offset",
                *feature_fields,
            )
        )
        latest_window = Window.partitionBy(
            "entity", "window_end", "window_size"
        ).orderBy(
            col("update_at").desc_nulls_last(),
            col("kafka_timestamp").desc_nulls_last(),
            col("source_partition").desc_nulls_last(),
            col("source_offset").desc_nulls_last(),
        )
        return (
            updates.withColumn("_rn", row_number().over(latest_window))
            .filter(col("_rn") == lit(1))
            .drop("_rn", "kafka_timestamp", "source_partition", "source_offset")
        )

    def merge_feature_state(self, updates: DataFrame, path: str, view_name: str) -> None:
        if updates.rdd.isEmpty():
            return

        session = updates.sparkSession
        updates.createOrReplaceTempView(view_name)
        update_assignments = ", ".join(
            f"t.`{field}` = s.`{field}`" for field in updates.columns
        )
        insert_columns = ", ".join(f"`{field}`" for field in updates.columns)
        insert_values = ", ".join(f"s.`{field}`" for field in updates.columns)

        session.sql(
            f"""
            MERGE INTO {_delta_table_ref(path)} AS t
            USING {view_name} AS s
            ON t.entity = s.entity
              AND t.window_end = s.window_end
              AND t.window_size = s.window_size
            WHEN MATCHED AND (t.update_at IS NULL OR s.update_at >= t.update_at)
              THEN UPDATE SET {update_assignments}
            WHEN NOT MATCHED
              THEN INSERT ({insert_columns}) VALUES ({insert_values})
            """
        )

    def compact_txn_rows(self, batch_df: DataFrame, batch_id: int) -> DataFrame:
        txns = (
            batch_df.filter(col("record_type") == lit("txn"))
            .filter(col("event_time").isNotNull())
            .withColumn(
                "pending_key",
                coalesce(
                    col("txn_id"),
                    col("key"),
                    concat_ws(
                        ":",
                        col("source_partition").cast("string"),
                        col("source_offset").cast("string"),
                    ),
                ),
            )
            .filter(col("pending_key").isNotNull())
            .select(
                "pending_key",
                lit(int(batch_id)).cast("long").alias("first_seen_batch_id"),
                current_timestamp().alias("first_seen_at"),
                "key",
                "source_partition",
                "source_offset",
                *ROW_OUTPUT_FIELDS,
            )
        )

        latest_window = Window.partitionBy("pending_key").orderBy(
            col("source_partition").desc_nulls_last(),
            col("source_offset").desc_nulls_last(),
        )
        return (
            txns.withColumn("_rn", row_number().over(latest_window))
            .filter(col("_rn") == lit(1))
            .drop("_rn", "source_partition", "source_offset")
        )

    def merge_pending_txns(self, txns: DataFrame) -> None:
        if txns.rdd.isEmpty():
            return

        session = txns.sparkSession
        view_name = "new_pending_txns"
        txns.createOrReplaceTempView(view_name)
        insert_columns = ", ".join(f"`{field}`" for field in txns.columns)
        insert_values = ", ".join(f"s.`{field}`" for field in txns.columns)

        session.sql(
            f"""
            MERGE INTO {_delta_table_ref(self.pending_txn_path)} AS t
            USING {view_name} AS s
            ON t.pending_key = s.pending_key
            WHEN NOT MATCHED
              THEN INSERT ({insert_columns}) VALUES ({insert_values})
            """
        )

    def _join_sender_state(self, txns: DataFrame, sender_state: DataFrame) -> DataFrame:
        enriched = txns
        for suffix in WINDOW_SUFFIXES:
            fields = [f"{metric}_{suffix}" for metric in SENDER_METRICS]
            state = (
                sender_state.filter(col("window_size") == lit(suffix))
                .select(
                    col("entity").alias(f"sender_entity_{suffix}"),
                    col("window_end").alias(f"sender_window_end_{suffix}"),
                    *[col(field) for field in fields],
                )
            )
            enriched = (
                enriched.join(
                    state,
                    (col("nameOrig") == col(f"sender_entity_{suffix}"))
                    & (col("event_time") == col(f"sender_window_end_{suffix}")),
                    "left",
                )
                .drop(f"sender_entity_{suffix}", f"sender_window_end_{suffix}")
            )
        return enriched

    def _join_receiver_state(
        self, txns: DataFrame, receiver_state: DataFrame
    ) -> DataFrame:
        enriched = txns
        for suffix in WINDOW_SUFFIXES:
            fields = [f"{metric}_{suffix}" for metric in RECEIVER_METRICS]
            state = (
                receiver_state.filter(col("window_size") == lit(suffix))
                .select(
                    col("entity").alias(f"receiver_entity_{suffix}"),
                    col("window_end").alias(f"receiver_window_end_{suffix}"),
                    *[col(field) for field in fields],
                )
            )
            enriched = (
                enriched.join(
                    state,
                    (col("nameDest") == col(f"receiver_entity_{suffix}"))
                    & (col("event_time") == col(f"receiver_window_end_{suffix}")),
                    "left",
                )
                .drop(f"receiver_entity_{suffix}", f"receiver_window_end_{suffix}")
            )
        return enriched

    def build_enriched_rows(self, ready_txns: DataFrame) -> DataFrame:
        session = ready_txns.sparkSession
        sender_state = session.read.format("delta").load(self.sender_state_path)
        receiver_state = session.read.format("delta").load(self.receiver_state_path)
        sender_enriched = self._join_sender_state(ready_txns, sender_state)
        return self._join_receiver_state(sender_enriched, receiver_state)

    def write_output_to_kafka(self, enriched: DataFrame) -> None:
        output_columns = [
            *[col(name) for name in ROW_OUTPUT_FIELDS],
            *[_zero_if_missing(name) for name in SENDER_FEATURE_FIELDS],
            *[_zero_if_missing(name) for name in RECEIVER_FEATURE_FIELDS],
        ]
        kafka_rows = enriched.select(
            col("key").cast("string").alias("key"),
            to_json(struct(*output_columns), {"ignoreNullFields": "false"}).alias(
                "value"
            ),
        )
        if kafka_rows.rdd.isEmpty():
            return
        (
            kafka_rows.write.format("kafka")
            .option("kafka.bootstrap.servers", self.bootstrap_servers)
            .option("topic", self.output_topic)
            .save()
        )

    def delete_emitted_pending(self, emitted_keys: DataFrame) -> None:
        if emitted_keys.rdd.isEmpty():
            return
        session = emitted_keys.sparkSession
        view_name = "emitted_pending_keys"
        emitted_keys.createOrReplaceTempView(view_name)
        session.sql(
            f"""
            MERGE INTO {_delta_table_ref(self.pending_txn_path)} AS t
            USING {view_name} AS s
            ON t.pending_key = s.pending_key
            WHEN MATCHED THEN DELETE
            """
        )

    def emit_ready_pending_txns(self, batch_id: int) -> None:
        pending = self.spark.read.format("delta").load(self.pending_txn_path)
        ready_cutoff = int(batch_id) - self.pending_delay_batches
        ready = pending.filter(col("first_seen_batch_id") <= lit(ready_cutoff))
        if ready.rdd.isEmpty():
            return

        ready.persist()
        try:
            enriched = self.build_enriched_rows(ready)
            self.write_output_to_kafka(enriched)
            self.delete_emitted_pending(ready.select("pending_key").distinct())
        finally:
            ready.unpersist()

    def process(self, batch_df: DataFrame, batch_id: int) -> None:
        self.ensure_state_tables()
        batch_df.persist()
        try:
            sender_updates = self.compact_feature_updates(
                batch_df, "sender_feature", SENDER_FEATURE_FIELDS
            )
            receiver_updates = self.compact_feature_updates(
                batch_df, "receiver_feature", RECEIVER_FEATURE_FIELDS
            )
            self.merge_feature_state(
                sender_updates, self.sender_state_path, "sender_feature_updates"
            )
            self.merge_feature_state(
                receiver_updates, self.receiver_state_path, "receiver_feature_updates"
            )

            new_txns = self.compact_txn_rows(batch_df, batch_id)
            self.merge_pending_txns(new_txns)
            self.emit_ready_pending_txns(batch_id)
        finally:
            batch_df.unpersist()


def start_stream(args: argparse.Namespace) -> None:
    spark = (
        SparkSession.builder.appName("delta-foreachbatch-concat-enrich-feats")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    rows = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.rows_topic,
            schema=ROW_SCHEMA,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.txn_max_offsets_per_trigger,
        )
        .filter(col("event_time").isNotNull())
    )
    sender_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.sender_features_topic,
            schema=SENDER_SCHEMA,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.window_feats_max_offsets_per_trigger,
        )
        .filter(col("window_end").isNotNull())
        .filter(col("nameOrig").isNotNull())
    )
    receiver_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.receiver_features_topic,
            schema=RECEIVER_SCHEMA,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.window_feats_max_offsets_per_trigger,
        )
        .filter(col("window_end").isNotNull())
        .filter(col("nameDest").isNotNull())
    )

    processor = DeltaFeatureJoinProcessor(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        state_location=args.state_location,
        pending_delay_batches=args.pending_delay_batches,
    )

    writer = (
        build_event_stream(rows, sender_features, receiver_features)
        .writeStream.foreachBatch(processor.process)
        .option("checkpointLocation", args.checkpoint_location)
        .outputMode("append")
    )
    if args.trigger_interval:
        writer = writer.trigger(processingTime=args.trigger_interval)

    writer.start().awaitTermination()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
