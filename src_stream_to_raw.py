from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, BooleanType
from pyspark.sql.functions import col, from_unixtime, to_timestamp

# 1) Start Spark
spark = SparkSession.builder.appName("CryptoStreamToRawParquet").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2) Define schema (important for streaming)
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("trade_time", LongType(), True),       # epoch ms
    StructField("is_buyer_maker", BooleanType(), True),
])

INPUT_DIR = "stream_data"
OUTPUT_DIR = "data_lake/raw"
CHECKPOINT_DIR = "checkpoints/raw"

# 3) Read JSON folder as a STREAM
df = (
    spark.readStream
    .format("json")
    .schema(schema)
    .load(INPUT_DIR)
)

# 4) Add readable timestamp column
df2 = df.withColumn(
    "event_time",
    to_timestamp(from_unixtime(col("trade_time") / 1000.0))
)

# 5) Write stream to Parquet (RAW lake)
q = (
    df2.writeStream
    .format("parquet")
    .option("path", OUTPUT_DIR)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .outputMode("append")
    .start()
)

print("✅ Spark RAW stream started -> writing Parquet to:", OUTPUT_DIR)
q.awaitTermination()

