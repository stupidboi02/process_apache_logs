import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from urllib.parse import unquote

spark = SparkSession.builder.appName("real_time_transform").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("clientip", StringType(), True),
    StructField("ident", StringType(), True),
    StructField("auth", StringType(), True),
    StructField("timestamp", StringType(), True),  
    StructField("verb", StringType(), True),
    StructField("request", StringType(), True),
    StructField("httpversion", StringType(), True),
    StructField("rawrequest", StringType(), True),
    StructField("response", StringType(), True),  
    StructField("bytes", StringType(), True),    
    StructField("referrer", StringType(), True),
    StructField("agent", StringType(), True),
    StructField("stackTrace", StringType(), True),
    StructField("_raw", StringType(), True)    
    ])  
# client_df = spark.read.csv("")
df = spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "kafka:9092") \
  .option("subscribe", "logstreaming") \
  .option("startingOffsets", "earliest") \
  .load()

df = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")

json_df = df.withColumn("msg", from_json(df['value'], schema))

speed_df = json_df.select("msg.*").drop("_raw","rawrequest","stackTrace")

decoded_url = udf(lambda x: unquote(x) if x else x, StringType())

speed_df = speed_df.filter(col("timestamp").isNotNull())

speed_df = speed_df.withColumn("timestamp", to_timestamp(col('timestamp'), "dd/MMM/yyyy:HH:mm:ss Z"))\
                    .withColumn("request", decoded_url(col('request')))\
                    .withColumn("bytes", col("bytes").cast(IntegerType()))\
                    .withColumn("referrer", trim(decoded_url(col("referrer"))))\
                    .withColumn("agent", trim(col("agent")))\
                    .withColumn("endpoint", split(col("request"), "/").getItem(1))\
                    .withColumn("response", col("response").cast(IntegerType()))


win = window(col("timestamp"), "2 minutes")
speed_df = speed_df.withWatermark("timestamp", "2 minutes")

# # Xử lý toàn bộ trong cùng 1 batch -> nếu tách ra spark sẽ phải đọc lại từ kafka
def process_batch(df, batch_id):
    df.cache()
    logging.info(f"Processing batch ID: {batch_id}")
    df.printSchema()
    df.show(5, truncate=False)
    # Tính metrics cảnh báo
    metrics_df = df.groupBy(win) \
        .agg(
            count("*").alias("total_requests"),
            sum(when(col("response") >= 400, 1).otherwise(0)).alias("error_count"),
            round(avg(col("bytes")), 2).alias("avg_bytes"),
            sum(when(col("agent").rlike("(?i)bot|spider|crawl"), 1).otherwise(0)).alias("bot_count"),
            sum(when((~col("referrer").contains("zanbil.ir")) & (col("referrer") != "-"), 1).otherwise(0)).alias("unknown_referrer_count"),        
            approx_count_distinct("clientip").alias("unique_ips")
        ) \
        .withColumn("request_rate", col("total_requests") / 5.0) \
        .withColumn("error_rate", col("error_count") / col("total_requests")) \
        .withColumn("bot_ratio", col("bot_count") / col("total_requests")) \
        .withColumn("unknown_referrer_ratio", col("unknown_referrer_count") / col("total_requests"))
    
    metrics_df.printSchema()

    metrics_df = metrics_df \
    .withColumn("window_start", date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) \

    # Ghi metrics_df vào Elasticsearch
    metrics_df.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "es01:9200") \
        .option("es.nodes.wan.only", "true") \
        .option("es.resource", "metrics") \
        .option("es.mapping.date.rich", "true") \
        .mode("append") \
        .save()

    # Tính Suspicious IPs
    suspicious_ips_df = df.groupBy(win, "clientip").count() \
        .filter(col("count") > 100) \
        .withColumnRenamed("count", "ip_request_count")
    
    suspicious_ips_df = suspicious_ips_df \
    .withColumn("window_start", date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) \

    suspicious_ips_df.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "es01:9200") \
        .option("es.nodes.wan.only", "true") \
        .option("es.resource", "suspicious_ips") \
        .option("es.mapping.date.rich", "true") \
        .mode("append") \
        .save()

    # Tính Hot Paths
    hot_paths_df = df.groupBy(win, "endpoint").count() \
        .join(metrics_df.select("window", "total_requests"), "window") \
        .withColumn("path_ratio", col("count") / col("total_requests")) \
        .filter(col("path_ratio") > 0.5)

    hot_paths_df = hot_paths_df \
    .withColumn("window_start", date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) \


    hot_paths_df.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "es01:9200") \
        .option("es.nodes.wan.only", "true") \
        .option("es.resource", "hot_paths") \
        .option("es.mapping.date.rich", "true") \
        .mode("append") \
        .save()

    # Ghi top URLs và IPs
    top_urls = df.groupBy("request").count().orderBy(col("count").desc()).limit(10)
    top_urls.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "es01:9200") \
        .option("es.nodes.wan.only", "true") \
        .option("es.mapping.id", "request") \
        .option("es.resource", "top_urls") \
        .mode("overwrite") \
        .save()

    top_ips = df.groupBy("clientip").count().orderBy(col("count").desc()).limit(10)
    top_ips.write \
        .format("org.elasticsearch.spark.sql") \
        .option("es.nodes", "es01:9200") \
        .option("es.nodes.wan.only", "true") \
        .option("es.mapping.id", "clientip") \
        .option("es.resource", "top_ips") \
        .mode("overwrite") \
        .save()
    
    df.unpersist()

speed_df.writeStream \
    .option("checkpointLocation", "hdfs://namenode:9000/tmp") \
    .foreachBatch(process_batch) \
    .start()

spark.streams.awaitAnyTermination()
