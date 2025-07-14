import argparse
from pyspark.sql import SparkSession
from scripts.etl.extract import extract_data
from scripts.etl.transform import clean_transform
from scripts.etl.load import load_to_postgres

def main(file_path, db_url, table, user, password, driver_path):
    spark = SparkSession.builder \
        .appName("RetailVision ETL Modular") \
        .config("spark.jars", driver_path) \
        .getOrCreate()

    df = extract_data(spark, file_path)
    df_clean = clean_transform(df)
    load_to_postgres(df_clean, db_url, table, user, password, driver_path)

    df_clean.show(5, truncate=True)
    print("✅ Rows written:", df_clean.count())
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="RetailVision Modular ETL")
    parser.add_argument("--file", required=True)
    parser.add_argument("--db_url", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--driver", required=True)
    args = parser.parse_args()

    main(args.file, args.db_url, args.table, args.user, args.password, args.driver)
