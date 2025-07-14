from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType
from great_expectations.dataset.sparkdf_dataset import SparkDFDataset
from great_expectations.render.renderer import ValidationResultsPageRenderer
from great_expectations.render.view import DefaultJinjaPageView
import logging
from pyspark.sql.functions import col, to_timestamp

#  Logging setup
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("RetailKafkaConsumer")

#  Create Spark session

spark = SparkSession.builder \
    .appName("RetailKafkaConsumer") \
    .config("spark.jars", ",".join([
        "jars/spark-sql-kafka-0-10_2.13-4.0.0.jar",
        "jars/spark-token-provider-kafka-0-10_2.13-4.0.0.jar",
        "jars/kafka-clients-3.6.1.jar",
        "jars/commons-pool2-2.11.1.jar",
        "jars/postgresql-42.7.3.jar"
    ])) \
    .getOrCreate()

print("✅ LOADED JARS:", spark.sparkContext._conf.get("spark.jars"))

#  Define schema
schema = StructType() \
    .add("sale_id", StringType()) \
    .add("customer_id", IntegerType()) \
    .add("store_id", IntegerType()) \
    .add("product_id", IntegerType()) \
    .add("price", DoubleType()) \
    .add("timestamp", StringType())

#  Kafka stream read
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "127.0.0.1:9092") \
    .option("subscribe", "sales_stream") \
    .option("startingOffsets", "earliest") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false")\
    .load()

json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

#  Validation function
def validate_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        logger.warning(f"⚠️ Batch {batch_id} is empty. Skipping.")
        return

    logger.info(f"🔍 Validating batch {batch_id}")
    dataset = SparkDFDataset(batch_df)
    dataset.set_default_expectation_argument("result_format", "SUMMARY")

    dataset.expect_column_values_to_not_be_null("sale_id")
    dataset.expect_column_values_to_be_between("price", 1.0, 10000.0)
    dataset.expect_column_values_to_be_in_set("store_id", [1, 2, 3, 4, 5])

    results = dataset.validate()

    html = DefaultJinjaPageView().render(
        ValidationResultsPageRenderer().render(results)
    )
    with open(f"/tmp/validation_report_batch_{batch_id}.html", "w") as f:
        f.write(html)

    if not results['success']:
        logger.error(f"❌ Data validation failed for batch {batch_id}. Skipping this batch.")
        return

    logger.info(f" Batch {batch_id} passed validation.")

#  Write function
def write_to_postgres(batch_df, batch_id):
    validate_batch(batch_df, batch_id)

    logger.info(f"📥 Writing batch {batch_id} to PostgreSQL...")
    batch_df = batch_df \
        .withColumn("sale_id", col("sale_id").cast("string")) \
        .withColumn("timestamp", to_timestamp(col("timestamp")))
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5433/retail_db") \
        .option("dbtable", "sales_stream") \
        .option("user", "retail") \
        .option("password", "retail123") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
    print(f"\n=== ✅ Batch {batch_id} Data ===")
    batch_df.show(truncate=False)
    logger.info(f" Batch {batch_id} written to PostgreSQL.")

#  Start streaming
json_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/tmp/spark_pg_checkpoint") \
    .start() \
    .awaitTermination()
