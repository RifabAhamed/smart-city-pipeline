from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg
from pyspark.sql.types import StructType, StringType, IntegerType, TimestampType

# Initialize Spark
spark = SparkSession.builder \
    .appName("SmartCityTraffic") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

# Define schema matching the producer
schema = StructType() \
    .add("sensor_id", StringType()) \
    .add("timestamp", TimestampType()) \
    .add("vehicle_count", IntegerType()) \
    .add("avg_speed", IntegerType())

# Read Stream from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "traffic-data") \
    .load()

# Parse JSON
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# 1. Real-time Alerting: Speed < 10km/h
critical_traffic = parsed_df.filter(col("avg_speed") < 10)
alert_query = critical_traffic.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

# 2. Windowing & Watermarking (Congestion Index)
windowed_df = parsed_df \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("sensor_id")
    ).agg(avg("avg_speed").alias("congestion_index"))

# Write windowed data to a local Parquet sink for Airflow to process later
sink_query = windowed_df.writeStream \
    .format("parquet") \
    .option("path", "data/traffic_sink") \
    .option("checkpointLocation", "data/checkpoints") \
    .outputMode("append") \
    .start()

spark.streams.awaitAnyTermination()