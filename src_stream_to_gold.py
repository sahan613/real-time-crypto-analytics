from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType, TimestampType
from pyspark.sql.functions import col, window, count, avg, min, max, sum

spark = SparkSession.builder.appName("CryptoRawToGoldMinute").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

RAW_DIR = "data_lake/raw"
GOLD_DIR = "data_lake/gold"
CHECKPOINT_DIR = "checkpoints/gold"

# Define schema to avoid inference issues in streaming
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("trade_time", LongType(), True),
    StructField("is_buyer_maker", BooleanType(), True),
    StructField("event_time", TimestampType(), True),
])

# Read RAW Parquet as a STREAM
raw_stream = (
    spark.readStream
    .format("parquet")
    .schema(schema)
    .load(RAW_DIR)
)

# 1-minute window aggregation (Power BI-ready)
gold_stream = (
    raw_stream
    .withWatermark("event_time", "2 minutes")  # allows append mode with windows
    .groupBy(
        col("symbol"),
        window(col("event_time"), "1 minute")
    )
    .agg(
        count("*").alias("trade_count"),
        avg("price").alias("avg_price"),
        min("price").alias("min_price"),
        max("price").alias("max_price"),
        sum("quantity").alias("total_quantity")
    )
    .select(
        col("symbol"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("trade_count"),
        col("avg_price"),
        col("min_price"),
        col("max_price"),
        col("total_quantity")
    )
)

q = (
    gold_stream.writeStream
    .format("parquet")
    .option("path", GOLD_DIR)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .outputMode("append")
    .start()
)

print("✅ GOLD stream started -> writing Parquet to:", GOLD_DIR)
q.awaitTermination()

