from pyspark.sql import SparkSession
from great_expectations.dataset import SparkDFDataset
import great_expectations as gx

context = gx.get_context()
suite_name = "sales_stream_suite"
suite = context.add_expectation_suite(expectation_suite_name=suite_name)

spark = 

context.save_expectation_suite(suite, suite_name)
spark = SparkSession.builder.appName("GE-Check").getOrCreate()

df = spark.read\
    .format("jdbc")\
    .option("url", "jdbc:postgresql://localhost:5433/retail_db") \
    .option("dbtable", "sales_stream") \
    .option("user", "retail") \
    .option("password", "retail123") \
    .load()

gedf = SparkDFDataset()

gedf.expect_column_to_exist("store_id")
gedf.expect_column_values_to_not_null("price")
gedf.expect_column_values_to_between("price", min_value=1, max_value=100000)
gedf.expect_column_values_to_be_unique("sale_id")
gedf.expect_column_values_to_be_in_set("store_id", [1, 2, 3, 4, 5])


result = context.validate(gedf, expectation_suite_name=suite_name)

from great_expectation.jupyter_ux.render import render_validation_operator_result
render_validation_operator_result(result)
