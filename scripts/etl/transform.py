from pyspark.sql.functions import col, to_timestamp

def clean_transform(df):
    return df.withColumn("transaction_datetime", to_timestamp(col("transaction_datetime"))) \
             .dropna(subset=["transaction_id", "store_id", "product_id", "sale_amount"]) \
             .withColumn("sale_amount", col("sale_amount").cast("double")) \
             .withColumn("quantity_sold", col("quantity_sold").cast("int"))
