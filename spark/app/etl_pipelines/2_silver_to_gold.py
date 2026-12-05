import spark_session
from pyspark.sql import functions as f, types as t
from delta.tables import DeltaTable

spark = spark_session.create_spark_session("silver_to_gold")
# shuufle zamani partitionlar yaranir ve neticede silvere partition sayi qeder parquet fayli yazilir.
# Buna gore de deltanin avtomatik birlesdirme ozelliyinden istifade ederek sadece bir parquet faylinin yaranmasina sebeb oluruq
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

"""********************* USERS DATA ************************"""

df_users_silver = spark.read.format("delta").load("s3a://silver/users")
print("(Users) Silver oxunduqdan sonra partition sayi:", df_users_silver.rdd.getNumPartitions())

if DeltaTable.isDeltaTable(spark, "s3a://gold/dim_users"):
    target_users = DeltaTable.forPath(spark, "s3a://gold/dim_users")
    (
        target_users.alias("t").merge(df_users_silver.alias("s"), "t.user_id = s.user_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )
    print("Gold: MERGE ugurla icra olundu.")
else:
    df_users_silver.write.format("delta").mode("overwrite").save("s3a://gold/dim_users")
    print("Gold: ilkin Gold cedveli yaradildi.")

print("Golddan gelen data: (Users)")
print("----------------------------------------------------------------------------")
df=spark.read.format("delta").load("s3a://gold/dim_users")
print("(Users) Gold oxunduqdan sonra partition sayi:", df.rdd.getNumPartitions())
df.show(200, truncate=False)


"""********************* PRODUCTS DATA ************************"""
df_products_silver = spark.read.format("delta").load("s3a://silver/products")
print("(Products) Silver oxunduqdan sonra partition sayi:", df_products_silver.rdd.getNumPartitions())
if DeltaTable.isDeltaTable(spark, "s3a://gold/dim_products"):
    target_products = DeltaTable.forPath(spark, "s3a://gold/dim_products")
    (
        target_products.alias("t").merge(df_products_silver.alias("s"), "t.product_id = s.product_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )
    print("Gold: MERGE uğurla icra olundu.")
else:
    df_products_silver.write.format("delta").mode("overwrite").save("s3a://gold/dim_products")
    print("Gold: ilkin Gold cedveli yaradildi.")

print("Golddan gelen data: (Products)")
print("----------------------------------------------------------------------------")
df=spark.read.format("delta").load("s3a://gold/dim_products")
print("(Products) Gold oxunduqdan sonra partition sayi:", df.rdd.getNumPartitions())
df.show(200, truncate=False)


"""********************* ORDERS DATA ************************"""
df_orders_silver = spark.read.format("delta").load("s3a://silver/orders")
print("(Orders) Silver oxunduqdan sonra partition sayi:", df_orders_silver.rdd.getNumPartitions())
df_orders_gold=df_orders_silver.withColumn(
    "unit_price",
    f.when(f.col("qty") > 0, (f.col("amount") / f.col("qty")).cast(t.DecimalType(10,2))).otherwise(0)
)
if DeltaTable.isDeltaTable(spark, "s3a://gold/fact_orders"):
    target_orders = DeltaTable.forPath(spark, "s3a://gold/fact_orders")
    (
        target_orders.alias("t").merge(df_orders_gold.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )
    print("Gold: MERGE ugurla icra olundu.")
else:
    df_orders_gold.write.format("delta").mode("overwrite").save("s3a://gold/fact_orders")
    print("Gold: ilkin Gold cedveli yaradildi.")

print("Golddan gelen data: (Orders)")
print("----------------------------------------------------------------------------")
df=spark.read.format("delta").load("s3a://gold/fact_orders")
print("(Orders) Gold oxunduqdan sonra partition sayi:", df.rdd.getNumPartitions())
df.show(200, truncate=False)

spark.stop()