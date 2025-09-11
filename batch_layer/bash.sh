#!/bin/bash
spark-submit \
    --master spark://spark-master:7077\
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.spark:spark-hive_2.12:3.5.0 \
  /mnt/bat/tf.py
