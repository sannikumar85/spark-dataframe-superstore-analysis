import os
print("JAVA_HOME =", os.environ.get("JAVA_HOME"))

from pyspark.sql import SparkSession

print("Starting Spark...")

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("Test") \
    .getOrCreate()

print("Spark Started!")