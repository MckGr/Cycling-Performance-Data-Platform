from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("CyclingAnalytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(
    "/opt/spark/output/parquet"
)

# Display number of CDC events
df.groupBy(
    "source_table",
    "operation"
).count().show()


# Select the latest event for each measurement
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


# Cycling activity statistics
statistics = (
    measurements
    .groupBy("activity_id")
    .agg(
        F.count("*").alias("measurements"),
        F.round(F.avg("power_w"), 2).alias("avg_power"),
        F.max("power_w").alias("max_power"),
        F.round(F.avg("heart_rate"), 2).alias("avg_hr"),
        F.round(F.avg("speed_kmh"), 2).alias("avg_speed"),
        F.round(F.avg("cadence"), 2).alias("avg_cadence")
    )
    .orderBy("activity_id")
)

statistics.show(20, truncate=False)

spark.stop()