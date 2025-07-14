def load_to_postgres(df, db_url, table, user, password, driver_path):
    df.write \
      .format("jdbc") \
      .option("url", db_url) \
      .option("dbtable", table) \
      .option("user", user) \
      .option("password", password) \
      .option("driver", "org.postgresql.Driver") \
      .mode("append") \
      .save()
