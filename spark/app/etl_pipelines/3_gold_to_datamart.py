import spark_session
from pyspark.sql import functions as f

def gold_to_postgres(df, table_name):
    df.write.format("jdbc")\
        .option("url", "jdbc:postgresql://postgres_service:5432/source_db")\
        .option("dbtable", f"data_mart.{table_name}")\
        .option("user", "source_user_eCommerce")\
        .option("password", "source_password_eCommerce")\
        .option("driver", "org.postgresql.Driver")\
        .option("truncate", "true")\
        .mode("overwrite")\
        .save()
spark =spark_session.create_spark_session("gold_to_datamart")

# gold layer oxunur
df_fact_orders = spark.read.format("delta").load("s3a://gold/fact_orders")
df_dim_products = spark.read.format("delta").load("s3a://gold/dim_products")
df_dim_users = spark.read.format("delta").load("s3a://gold/dim_users")

df_agg_daily_sales = df_fact_orders.groupBy(f.col("processing_date").alias("order_date"))\
    .agg(
        f.count("order_id").alias("total_orders"),
        f.sum("qty").alias("total_items_sold"),
        f.sum("amount").alias("total_revenue"),
        f.avg("amount").alias("avg_order_value"),
    )
df_agg_daily_sales.write.format("delta").mode("overwrite").save("s3a://gold/agg_daily_sales")
gold_to_postgres(df_agg_daily_sales, "agg_daily_sales")

df_agg_product_performance = (
    df_fact_orders.alias("f").join(df_dim_products.alias("p"), on=f.col("f.p_id") == f.col("p.product_id"), how="inner")
    .groupBy(
        f.col("p.product_id").alias("product_id"),
        f.col("p.product_name"),
        f.col("p.category"),
    )
    .agg(
        f.sum(f.col("f.qty")).alias("total_units_sold"),
        f.sum(f.col("f.amount")).alias("total_revenue"),
    )
)

df_agg_product_performance.write.format("delta").mode("overwrite").save("s3a://gold/agg_product_performance")
gold_to_postgres(df_agg_product_performance, "agg_product_performance")

df_agg_user_analytics = (
    df_fact_orders.alias("f").join(df_dim_users.alias("u"), on=f.col("f.u_id") == f.col("u.user_id"), how="inner")
    .groupBy(
        f.col("u.user_id").alias("user_id"),
        f.col("u.full_name"),
    )
    .agg(
        f.count(f.col("f.order_id")).alias("total_orders_count"),
        f.sum(f.col("f.amount")).alias("total_spent_amount"),
        f.max(df_fact_orders["processing_date"]).alias("last_order_date")
    )
)
df_agg_user_analytics.write.format("delta").mode("overwrite").save("s3a://gold/agg_user_analytics")
gold_to_postgres(df_agg_user_analytics, "agg_user_analytics")

spark.stop()