import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from urllib.parse import unquote

spark = SparkSession.builder.appName("extract").getOrCreate()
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

df = spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "kafka:9092") \
  .option("subscribe", "logstreaming") \
  .option("startingOffsets", "earliest") \
  .load()

df = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")

json_df = df.withColumn("msg", from_json(df['value'], schema))

speed_df = json_df.select("msg.*")\
          .drop("_raw","rawrequest")

# Write raw to HDFS
df_parsed = json_df.select("msg.*") \
            .withColumn("timestamp", to_timestamp(col("timestamp"), "dd/MMM/yyyy:HH:mm:ss Z")) \
            .withColumn("year", year(col("timestamp")))\
            .withColumn("month", month(col("timestamp")))\
            .withColumn("day", dayofmonth(col("timestamp")))\
            .withColumn("hour", hour(col("timestamp")))\
            .withColumn("minute", minute(col('timestamp')))

# query_test = df_parsed.writeStream \
#     .format("console") \
#     .outputMode("append") \
#     .start()

query = df_parsed.writeStream \
        .format("parquet") \
        .option("path", "hdfs://namenode:9000/staging/weblog") \
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoint") \
        .partitionBy("year", "month", "day", "hour", "minute") \
        .outputMode("append") \
        .start()

print(datetime.datetime.now())

spark.streams.awaitAnyTermination()
