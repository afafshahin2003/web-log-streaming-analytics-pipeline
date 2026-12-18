from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pathlib import Path

BASE_DIR = Path.home() / "web-log-pipeline"

# Create Spark session
spark = SparkSession.builder \
    .appName("WebLog-Kafka-Streaming") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Connect to Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "web-logs") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "1000") \
    .load()

print("===== KAFKA STREAM SCHEMA =====")
kafka_df.printSchema()

# Convert binary messages to readable text
logs_df = kafka_df.select(
    col("value").cast("string").alias("raw_log"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp")
)

# Start streaming query
query = logs_df.writeStream \
    .queryName("KafkaRawLogs") \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "true") \
    .option("numRows", "5") \
    .option(
        "checkpointLocation",
        str(BASE_DIR / "checkpoints/spark-kafka-test")
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()
