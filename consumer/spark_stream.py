from pyspark.sql.functions import *
from pyspark.sql.types import *

spark.conf.set(
    "fs.azure.account.key.<storage>.dfs.core.windows.net",
    "YOUR_STORAGE_KEY"
)
# =========================
# 1. DEFINE SCHEMA
# =========================
schema = StructType() \
    .add("user", "string") \
    .add("text", "string") \
    .add("sentiment", "string") \
    .add("timestamp", "double")

# =========================
# 2. READ FROM KAFKA (EVENT HUB)
# =========================
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "<namespace>.servicebus.windows.net:9093") \
    .option("subscribe", "tweets") \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option(
        "kafka.sasl.jaas.config",
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="YOUR_CONNECTION_STRING";'
    ) \
    .option("kafka.request.timeout.ms", "60000") \
    .option("kafka.session.timeout.ms", "30000")\
    .option("startingOffsets", "latest") \
    .load()

# =========================
# 3. PARSE JSON DATA
# =========================
tweets = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# =========================
# 4. CLEAN TEXT
# =========================
cleaned = tweets \
    .withColumn("clean_text", lower(col("text"))) \
    .withColumn("clean_text", regexp_replace(col("clean_text"), "[^a-zA-Z0-9# ]", ""))

# =========================
# 5. EXTRACT HASHTAG
# =========================
hashtags = cleaned.withColumn(
    "hashtag",
    regexp_extract(col("clean_text"), "(#\\w+)", 1)
)

# =========================
# 6. SENTIMENT SCORING (RULE BASED)
# =========================
sentiment_scored = hashtags.withColumn(
    "sentiment_score",
    when(col("clean_text").contains("good"), 1)
    .when(col("clean_text").contains("great"), 1)
    .when(col("clean_text").contains("awesome"), 1)
    .when(col("clean_text").contains("bad"), -1)
    .when(col("clean_text").contains("terrible"), -1)
    .otherwise(0)
)

# =========================
# 7. ADD PROCESSING TIME
# =========================
enriched = sentiment_scored.withColumn(
    "processed_time",
    current_timestamp()
)

# =========================
# 8. WINDOW AGGREGATION
# =========================
windowed_counts = enriched \
    .withWatermark("processed_time", "1 minute") \
    .groupBy(
        window(col("processed_time"), "30 seconds"),
        col("hashtag")
    ).count()

# =========================
# 9. WORD COUNT
# =========================
words = enriched.select(
    explode(split(col("clean_text"), " ")).alias("word")
)

word_count = words.groupBy("word").count()

# =========================
# 10. WRITE OUTPUT (DELTA)
# =========================

# Enriched Data
query1 = enriched.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "abfss://tweets-data@<storage>.dfs.core.windows.net/checkpoints/enriched") \
    .start("abfss://tweets-data@<storage>.dfs.core.windows.net/enriched_output")

# Window Aggregation
query2 = windowed_counts.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "abfss://tweets-data@<storage>.dfs.core.windows.net/checkpoints/window") \
    .start("abfss://tweets-data@<storage>.dfs.core.windows.net/window_output")

# Word Count
query3 = word_count.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .option("checkpointLocation", "abfss://tweets-data@<storage>.dfs.core.windows.net/checkpoints/wordcount") \
    .start("abfss://tweets-data@<storage>.dfs.core.windows.net/wordcount_output")

# =========================
# 11. START STREAMING
# =========================
query1.awaitTermination()
query2.awaitTermination()
query3.awaitTermination()
















