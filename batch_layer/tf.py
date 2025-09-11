from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from urllib.parse import unquote

spark = SparkSession \
    .builder \
    .appName("Batch Transform") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.type", "hive") \
    .config("spark.sql.catalog.iceberg.uri", "thrift://hive-metastore:9083") \
    .config("spark.sql.catalog.iceberg.warehouse", "hdfs://namenode:9000/warehouse") \
    .config("spark.sql.defaultCatalog", "iceberg") \
    .enableHiveSupport()\
    .getOrCreate()

decode_url = udf(lambda x: unquote(x) if x else x, StringType())

if __name__ == "__main__":
    print("Reading data from HDFS...")
    try:
        df = spark.read.parquet("hdfs://namenode:9000/staging/weblog")
    except Exception as e:
        print(f"Error reading Parquet file: {e}")
        spark.stop()
        exit(1)

    print("Cleaning and transforming data...")
    df = df.drop("rawrequest", "stackTrace", "year", "month", "day", "hour", "minute", "_raw") \
           .withColumn("bytes", col("bytes").cast("int")) \
           .withColumn("response", col("response").cast("int")) \
           .withColumn("request", decode_url(col("request")))
    
    df = df.withColumn("clean_url", regexp_replace("request", r"^/m/", "/")) \
           .withColumn("endpoint", split(col("clean_url"), "/").getItem(1)) \
           .withColumn("product", when(col("endpoint").rlike("^browse"), split(col("clean_url"), "/").getItem(2)).otherwise(None))

    df = df.withColumn("endpoint", regexp_extract(col("endpoint"), r"^[^?]+", 0)) \
           .withColumn("device", when(col("agent").rlike("(?i)mobile|android|iphone|ipod|ipad|blackberry|windows phone"), "mobile")
                              .otherwise("desktop")) \
           .withColumn("is_bot", when(col("agent").rlike("(?i)bot|crawler|spider|curl|wget|scrapy|amp|cloudflare"), True)
                              .otherwise(False))

    df = df.drop("clean_url", "agent", "referrer", "ident", "auth")

    print("Creating database and table...")
    try:
        spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.logs_db")
        print("Database logs_db created or already exists.")
        spark.sql(
            """
            CREATE TABLE IF NOT EXISTS iceberg.logs_db.cleaned_logs (
                clientip STRING,
                timestamp TIMESTAMP,
                verb STRING,
                request STRING,
                httpversion STRING,
                response INT,
                bytes INT,
                endpoint STRING,
                product STRING,
                device STRING,
                is_bot BOOLEAN
            )
            USING iceberg
            PARTITIONED BY (days(timestamp))
            """
            
        )
        print("Table cleaned_logs created or already exists.")
        spark.sql("SHOW TABLES IN logs_db").show()  # Debug
    except Exception as e:
        print(f"Error creating database or table: {e}")
        spark.stop()
        exit(1)

    print("Writing data to iceberg.logs_db.cleaned_logs...")
    try:
        df.writeTo("iceberg.logs_db.cleaned_logs").append()
        print("Successfully wrote data to the Iceberg table!")
    except Exception as e:
        print(f"Error writing to Iceberg table: {e}")
        spark.stop()
        exit(1)

    spark.stop()