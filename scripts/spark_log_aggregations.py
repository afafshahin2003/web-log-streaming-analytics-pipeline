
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
    .appName("WebLog-Streaming-Aggregations")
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


from pyspark.sql.functions import lower

ua = lower(coalesce(col("user_agent"), lit("")))
url = lower(coalesce(col("url"), lit("")))
ref = lower(coalesce(col("referrer"), lit("")))

output_df = (
    output_df.filter(col("is_valid"))

    .withColumn(
        "is_bot",
        ua.rlike("bot|crawler|spider|slurp")
    )

    .withColumn(
        "bot_name",
        when(ua.contains("googlebot"), "Googlebot")
        .when(ua.contains("bingbot"), "Bingbot")
        .when(ua.contains("ahrefsbot"), "AhrefsBot")
        .when(ua.contains("yandexbot"), "YandexBot")
        .when(col("is_bot"), "Other Bot")
        .otherwise("Not Bot")
    )

    .withColumn(
        "browser",
        when(col("is_bot"), "Bot")
        .when(ua.rlike("edg/|edge/|edga/|edgios/"), "Edge")
        .when(ua.rlike("opr/|opera"), "Opera")
        .when(ua.rlike("chrome|crios"), "Chrome")
        .when(ua.rlike("firefox|fxios"), "Firefox")
        .when(ua.contains("safari"), "Safari")
        .when(ua.rlike("msie|trident"), "Internet Explorer")
        .otherwise("Unknown")
    )

    .withColumn(
        "operating_system",
        when(ua.contains("android"), "Android")
        .when(ua.rlike("iphone|ipad|ipod"), "iOS")
        .when(ua.contains("windows"), "Windows")
        .when(ua.contains("mac os"), "macOS")
        .when(ua.contains("linux"), "Linux")
        .otherwise("Unknown")
    )

    .withColumn(
        "device_type",
        when(col("is_bot"), "Bot")
        .when(ua.rlike("ipad|tablet"), "Tablet")
        .when(ua.contains("android") & ~ua.contains("mobile"), "Tablet")
        .when(ua.rlike("mobile|iphone|android"), "Mobile")
        .when(ua.rlike("windows|macintosh|linux"), "Desktop")
        .otherwise("Unknown")
    )

    .withColumn(
        "traffic_source",
        when(ref == "", "Direct / Unknown")
        .when(ref.rlike("^https?://([^/]+[.])?zanbil[.]ir([/:]|$)"), "Internal")
        .when(ref.rlike("^https?://([^/]+[.])?google[.][a-z.]+([/:]|$)"), "Google")
        .when(ref.rlike("^https?://([^/]+[.])?bing[.]com([/:]|$)"), "Bing")
        .otherwise("External Referral")
    )

    .withColumn(
        "request_category",
        when(url.rlike("^/(m/)?product(/|$)"), "Product")
        .when(url.startswith("/image/"), "Image")
        .when(url.startswith("/filter"), "Filter")
        .when(url.startswith("/search"), "Search")
        .when(url.startswith("/basket"), "Basket")
        .when(url.startswith("/content"), "Content")
        .when(url == "/", "Home")
        .otherwise("Other")
    )

    .withColumn(
        "status_category",
        when(col("status_code").between(100, 199), "Informational")
        .when(col("status_code").between(200, 299), "Success")
        .when(col("status_code").between(300, 399), "Redirection")
        .when(col("status_code").between(400, 499), "Client Error")
        .when(col("status_code").between(500, 599), "Server Error")
        .otherwise("Unknown")
    )

    .withColumn(
        "is_error",
        col("status_code") >= 400
    )
)


from pyspark.sql.functions import (
    window, count, sum as spark_sum,
    avg, round as spark_round
)

metrics_df = (
    output_df
    .withWatermark("ingestion_timestamp", "2 minutes")

    .groupBy(
        window(col("ingestion_timestamp"), "1 minute")
    )

    .agg(
        count("*").alias("total_requests"),

        spark_sum(
            when(col("status_code").between(200, 299), 1)
            .otherwise(0)
        ).alias("successful_requests"),

        spark_sum(
            when(col("is_error"), 1).otherwise(0)
        ).alias("failed_requests"),

        spark_sum(
            when(col("status_code").between(400, 499), 1)
            .otherwise(0)
        ).alias("client_errors"),

        spark_sum(
            when(col("status_code").between(500, 599), 1)
            .otherwise(0)
        ).alias("server_errors"),

        spark_sum(
            when(col("is_bot"), 1).otherwise(0)
        ).alias("bot_requests"),

        spark_sum(
            when(~col("is_bot"), 1).otherwise(0)
        ).alias("non_bot_requests"),

        spark_sum("response_bytes")
        .alias("total_response_bytes"),

        avg("response_bytes")
        .alias("avg_response_bytes")
    )

    .withColumn(
        "error_rate",
        spark_round(
            col("failed_requests") * 100.0 /
            col("total_requests"), 2
        )
    )

    .withColumn(
        "bot_percentage",
        spark_round(
            col("bot_requests") * 100.0 /
            col("total_requests"), 2
        )
    )

    .withColumn(
        "response_volume_mb",
        spark_round(
            col("total_response_bytes") / 1000000.0, 2
        )
    )

    .withColumn(
        "requests_per_second",
        spark_round(
            col("total_requests") / 60.0, 2
        )
    )

    .withColumn(
        "avg_response_bytes",
        spark_round(col("avg_response_bytes"), 2)
    )

    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "total_requests",
        "successful_requests",
        "failed_requests",
        "client_errors",
        "server_errors",
        "error_rate",
        "bot_requests",
        "non_bot_requests",
        "bot_percentage",
        "total_response_bytes",
        "response_volume_mb",
        "avg_response_bytes",
        "requests_per_second"
    )
)

print("===== STREAMING KPI SCHEMA =====")
metrics_df.printSchema()

query = (
    metrics_df.writeStream
    .queryName("WebLogKPIs")
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .option("numRows", "20")
    .option(
        "checkpointLocation",
        str(BASE_DIR / "checkpoints/spark-log-aggregations")
    )
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
