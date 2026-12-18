from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WebLogPipeline-Test") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

data = [
    ("GET", 200),
    ("GET", 404),
    ("POST", 200),
    ("GET", 500),
    ("GET", 200)
]

df = spark.createDataFrame(data, ["method", "status"])

print("===== SPARK VERSION =====")
print(spark.version)

print("===== ORIGINAL DATA =====")
df.show()

print("===== SCHEMA =====")
df.printSchema()

print("===== REQUESTS BY STATUS =====")
df.groupBy("status").count().show()

input("Press Enter to stop Spark...")

spark.stop()
