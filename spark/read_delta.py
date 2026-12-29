from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark_session import create_spark

DELTA_PATH = "s3a://cycling-lake/cdc_events"


def main():

    spark = create_spark("CyclingDeltaAnalytics")

    spark.sparkContext.setLogLevel("WARN")

    df = (
        spark.read
        .format("delta")
        .load(DELTA_PATH)
    )

    print(f"Total CDC events: {df.count()}")

    # CDC statistics
    df.groupBy(
        "source_table",
        "operation"
    ).count().show()

    # Find latest measurements
    window = (
        Window.partitionBy("measurement_id")
        .orderBy(F.col("offset").desc())
    )

    measurements = (
        df.filter(
            F.col("source_table") == "measurements"
        )
        .withColumn(
            "row_number",
            F.row_number().over(window)
        )
        .filter(F.col("row_number") == 1)
        .filter(F.col("operation") != "d")
        .filter(F.col("is_valid_measurement") == True)
    )

    print(f"Current measurements: {measurements.count()}")

    # Activity statistics
    statistics = (
        measurements
        .groupBy("activity_id")
        .agg(
            F.count("*").alias("measurements"),
            F.round(F.avg("power_w"), 2).alias("avg_power"),
            F.max("power_w").alias("max_power"),
            F.round(F.avg("heart_rate"), 2).alias("avg_hr"),
            F.round(F.avg("speed_kmh"), 2).alias("avg_speed")
        )
        .orderBy("activity_id")
    )

    statistics.show(20, truncate=False)

    # Delta Lake transaction history
    spark.sql(
        f"DESCRIBE HISTORY delta.`{DELTA_PATH}`"
    ).select(
        "version",
        "timestamp",
        "operation"
    ).show(truncate=False)

    duplicates = (
    df.groupBy("topic", "partition", "offset")
    .count()
    .filter(F.col("count") > 1)
    .count()
    )

    print(f"Duplicate Kafka events: {duplicates}")

    spark.stop()


if __name__ == "__main__":
    main()