from pyspark.sql import SparkSession

def extract_data(spark, file_path):
    return spark.read.csv(file_path, header=True, inferSchema=True)
