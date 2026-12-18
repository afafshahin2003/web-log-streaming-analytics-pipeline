
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, regexp_extract, try_to_timestamp,
    when, trim, length, upper, lit, sha2, coalesce
)
from pathlib import Path

BASE_DIR = Path.home() / "web-log-pipeline"

# 1. Initialize Spark
spark = (
    SparkSession.builder
    .appName("WebLog-Parsing-Cleaning")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Read streaming data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "web-logs")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "1000")
    .load()
)

# 3. Convert Kafka binary values to strings
raw_df = kafka_df.select(
    col("value").cast("string").alias("raw_log"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("ingestion_timestamp")
)

# 4. Define the log format
pattern = (
    r'^(\S+) \S+ \S+ '
    r'\[([^\]]+)\] '
    r'"(\S+) (\S+) (\S+)" '
    r'(\d{3}) (\d+|-) '
    r'"([^"]*)" '
    r'"([^"]*)"'
    r'(?: "([^"]*)")?\s*$'
)

# 5. Extract individual fields
parsed_df = raw_df.select(
    "*",
    regexp_extract("raw_log", pattern, 1).alias("client_ip"),
    regexp_extract("raw_log", pattern, 2).alias("event_time"),
    regexp_extract("raw_log", pattern, 3).alias("method"),
    regexp_extract("raw_log", pattern, 4).alias("url"),
    regexp_extract("raw_log", pattern, 5).alias("protocol"),
    regexp_extract("raw_log", pattern, 6).alias("status_code"),
    regexp_extract("raw_log", pattern, 7).alias("response_bytes"),
    regexp_extract("raw_log", pattern, 8).alias("referrer"),
    regexp_extract("raw_log", pattern, 9).alias("user_agent"),
    regexp_extract("raw_log", pattern, 10).alias("extra_field")
)

# 6. Convert data types
cleaned_df = (
    parsed_df
    .withColumn(
        "event_timestamp",
        try_to_timestamp(
            col("event_time"),
            lit("dd/MMM/yyyy:HH:mm:ss Z")
        )
    )
    .withColumn(
        "status_code",
        col("status_code").cast("int")
    )
    .withColumn(
        "response_bytes",
        when(
            col("response_bytes") == "-",
            lit(None)
        ).otherwise(col("response_bytes")).cast("long")
    )
    .withColumn("method", upper(trim(col("method"))))
)

# 7. Handle missing optional values
for field in ["referrer", "user_agent", "extra_field"]:
    cleaned_df = cleaned_df.withColumn(
        field,
        when(
            (col(field) == "-") | (col(field) == ""),
            lit(None)
        ).otherwise(col(field))
    )

# 8. Validate records
cleaned_df = cleaned_df.withColumn(
    "is_valid",
    coalesce(
        (
            (length(col("client_ip")) > 0) &
            col("event_timestamp").isNotNull() &
            (length(col("method")) > 0) &
            (length(col("url")) > 0) &
            col("status_code").between(100, 599)
        ),
        lit(False)
    )
)

# 9. Pseudonymize client IP
cleaned_df = cleaned_df.withColumn(
    "client_id",
    when(
        col("is_valid"),
        sha2(col("client_ip"), 256)
    )
)

# 10. Select structured output
output_df = cleaned_df.select(
    "client_id",
    "event_timestamp",
    "method",
    "url",
    "protocol",
    "status_code",
    "response_bytes",
    "referrer",
    "user_agent",
    "extra_field",
    "kafka_partition",
    "kafka_offset",
    "ingestion_timestamp",
    "is_valid"
)

print("===== CLEANED STREAM SCHEMA =====")
output_df.printSchema()

# 11. Display streaming results
query = (
    output_df.writeStream
    .queryName("ParsedWebLogs")
    .format("console")
    .outputMode("append")
    .option("truncate", "true")
    .option("numRows", "10")
    .option(
        "checkpointLocation",
        str(BASE_DIR / "checkpoints/spark-log-parser")
    )
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
 
