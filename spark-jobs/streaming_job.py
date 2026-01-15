from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

# Create a SparkSession
spark = SparkSession.builder \
    .appName("KafkaStreamingAnalytics") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:2.4.7") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

event_schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])


df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "user-events") \
    .option("startingOffsets", "earliest") \
    .load()

events_df = df.select(
    from_json(col("value").cast("string"), event_schema).alias("data")
).select("data.*")

event_counts = events_df \
    .groupBy("event_type") \
    .agg(count("*").alias("total_count"))

user_revenue = events_df \
    .filter(col("event_type") == "purchase") \
    .groupBy("user_id") \
    .agg(
        count("*").alias("purchase_count"),
        spark_sum("price").alias("total_spent")
    )

query1 = event_counts \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .queryName("event_counts") \
    .start()

query2 = user_revenue \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .queryName("user_revenue") \
    .start()

print("Streaming started... waiting for data")

# Keep running
spark.streams.awaitAnyTermination()