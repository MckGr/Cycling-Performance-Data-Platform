from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    LongType
)

KAFKA_SERVER = "kafka:29092"

TOPICS = ",".join([
    "cycling.public.cyclists",
    "cycling.public.activities",
    "cycling.public.measurements"
])

OUTPUT_PATH = "/opt/spark/output/parquet"
CHECKPOINT_PATH = "/opt/spark/output/checkpoints"


# Schema for database records
record_schema = StructType([
    StructField("cyclist_id", IntegerType()),
    StructField("name", StringType()),
    StructField("age", IntegerType()),
    StructField("weight_kg", DoubleType()),
    StructField("ftp_watts", IntegerType()),

    StructField("activity_id", IntegerType()),
    StructField("activity_type", StringType()),
    StructField("activity_date", IntegerType()),
    StructField("status", StringType()),

    StructField("measurement_id", IntegerType()),
    StructField("elapsed_sec", IntegerType()),
    StructField("power_w", IntegerType()),
    StructField("heart_rate", IntegerType()),
    StructField("speed_kmh", DoubleType()),
    StructField("cadence", IntegerType())
])


# Schema for Debezium CDC messages
event_schema = StructType([
    StructField("before", record_schema),
    StructField("after", record_schema),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),

    StructField("source", StructType([
        StructField("table", StringType()),
        StructField("lsn", LongType()),
        StructField("ts_ms", LongType())
    ]))
])


def main():

    spark = (
        SparkSession.builder
        .appName("CyclingPerformanceStreaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Read streaming data from Kafka
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", TOPICS)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Deserialize JSON messages
    parsed_df = (
        raw_df
        .select(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("value").cast("string").alias("raw_json")
        )
        .withColumn(
            "event",
            F.from_json("raw_json", event_schema)
        )
        .filter(
            F.col("event.op").isin("r", "c", "u", "d")
        )
    )

    # Handle INSERT, UPDATE, READ and DELETE
    records_df = (
        parsed_df
        .withColumn(
            "record",
            F.coalesce(
                F.col("event.after"),
                F.col("event.before")
            )
        )
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "raw_json",
            F.col("event.op").alias("operation"),
            F.col("event.source.table").alias("source_table"),
            F.col("event.ts_ms").alias("event_ts_ms"),
            "record.*"
        )
    )

    # Identify non-deleted cycling measurements
    is_measurement = (
        (F.col("source_table") == "measurements")
        & (F.col("operation") != "d")
    )

    # Transform records
    processed_df = (
        records_df

        .withColumn(
            "event_timestamp",
            F.expr("timestamp_millis(event_ts_ms)")
        )

        .withColumn(
            "activity_date",
            F.date_add(
                F.lit("1970-01-01").cast("date"),
                F.col("activity_date")
            )
        )

        .withColumn(
            "speed_mps",
            F.when(
                is_measurement,
                F.round(F.col("speed_kmh") / 3.6, 2)
            )
        )

        .withColumn(
            "ftp_w_per_kg",
            F.when(
                (F.col("source_table") == "cyclists")
                & (F.col("operation") != "d")
                & (F.col("weight_kg") > 0),
                F.round(
                    F.col("ftp_watts") / F.col("weight_kg"),
                    2
                )
            )
        )

        .withColumn(
            "is_valid_measurement",
            F.when(
                is_measurement,
                F.coalesce(
                    F.col("power_w").between(0, 2500)
                    & F.col("heart_rate").between(0, 250)
                    & F.col("speed_kmh").between(0, 150)
                    & F.col("cadence").between(0, 250),
                    F.lit(False)
                )
            )
        )
    )

    # Display records in console
    console_query = (
        processed_df
        .select(
            "source_table",
            "operation",
            "measurement_id",
            "activity_id",
            "power_w",
            "heart_rate",
            "speed_kmh",
            "speed_mps",
            "is_valid_measurement"
        )
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 20)
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_PATH}/console"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    # Save processed records in Parquet
    parquet_query = (
        processed_df
        .writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_PATH}/parquet"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()