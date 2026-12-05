import spark_session, argparse, sys, datetime
from pyspark.sql import functions as f, Window
from delta.tables import DeltaTable 
#processing_date=datetime.datetime(2026,11,12)

parser = argparse.ArgumentParser()
parser.add_argument("--processing_date")
args = parser.parse_args()
processing_date=args.processing_date 
processing_date=processing_date.split(" ")[0]

spark = spark_session.create_spark_session("bronze_to_silver")
# shuufle zamani partitionlar yaranir ve neticede silvere partition sayi qeder parquet fayli yazilir.
# Buna gore de deltanin avtomatik birlesdirme ozelliyinden istifade ederek sadece bir parquet faylinin yaranmasina sebeb oluruq
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")


"""********************* USERS DATA ************************"""
df_users_bronze=spark.read.format("delta").load("s3a://bronze/users").filter(f.col("processing_date") == processing_date)
print("(Users) Bronze oxunduqdan sonra partition sayi:", df_users_bronze.rdd.getNumPartitions())
df_users_clean = df_users_bronze \
    .withColumnRenamed("id", "user_id")\
    .withColumn(
        "email",
        f.when(f.col("email") == "invalid_email_format", None).when(~f.col("email").contains("@"), None)\
        .otherwise(f.lower(f.trim(f.regexp_replace(f.col("email"), "[!#$]", "")))))\
    .withColumn(
        "full_name", 
        f.initcap(f.trim(f.regexp_replace(
            f.regexp_replace(f.col("full_name"), "[!#$]", ""),
            " +", 
            " "           
        ))))\
    .withColumn("phone", f.when(f.col("phone") == "N/A", None).otherwise(f.col("phone")))

window_spec = Window.partitionBy("user_id").orderBy(f.col("kafka_offset").desc(), f.col("kafka_timestamp").desc())
df_bronze_to_silver_users = df_users_clean \
    .withColumn("row_number", f.row_number().over(window_spec))\
    .withColumn("ingestion_at", f.current_timestamp())\
    .filter(f.col("row_number") == 1).drop("row_number").drop("kafka_offset")
print("(Users) Silvere yazilmadan evvel partition sayi:", df_bronze_to_silver_users.rdd.getNumPartitions())

if DeltaTable.isDeltaTable(spark, "s3a://silver/users"):
    target_silver_table = DeltaTable.forPath(spark, "s3a://silver/users")
    target_silver_table.alias("target") \
        .merge(
            source=df_bronze_to_silver_users.alias("source"),
            condition="target.user_id = source.user_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()  
    print("Users: MERGE (Upsert) ugurla icra olundu!")
else:
    df_bronze_to_silver_users.write.format("delta").mode("overwrite").save("s3a://silver/users")        
    print("Users: Silver cedveli yaradildi!")

print("silverden gelen data: (Users)")
print("----------------------------------------------------------------------------")
df_bronze_to_silver_users=spark.read.format("delta").load("s3a://silver/users")
df_bronze_to_silver_users.show(200, truncate=False)


"""********************* PRODUCTS DATA ************************"""
df_products_bronze = spark.read.format("delta").load("s3a://bronze/products").filter(f.col("processing_date") == processing_date)
print("(Products) Bronze oxunduqdan sonra partition sayi:", df_products_bronze.rdd.getNumPartitions())
#df_products_bronze.orderBy("kafka_offset").show(30, truncate=False)

df_products_clean = df_products_bronze \
    .select(
        f.col("p_id").alias("product_id"),
        f.trim(f.col("p_name")).alias("product_name"),
        f.trim(f.col("categories")).alias("category"),
        f.col("price").cast("decimal(10,2)").alias("price"),
        f.col("created_at"),
        f.col("ingestion_date"),
        f.col("ingestion_at"),
        "kafka_offset",
        "kafka_timestamp",
        "processing_date"
    )

window_spec = Window.partitionBy("product_id").orderBy(f.col("kafka_offset").desc(), f.col("kafka_timestamp").desc())
df_bronze_to_silver_products = df_products_clean \
    .withColumn("row_number", f.row_number().over(window_spec))\
    .withColumn("ingestion_at", f.current_timestamp())\
    .filter(f.col("row_number") == 1).drop("row_number").drop("kafka_offset")
print("(Products) Silvere yazilmadan evvel partition sayi:", df_bronze_to_silver_products.rdd.getNumPartitions())

if DeltaTable.isDeltaTable(spark, "s3a://silver/products"):
    target = DeltaTable.forPath(spark, "s3a://silver/products")
    target.alias("t").merge(
        df_bronze_to_silver_products.alias("s"), "t.product_id = s.product_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Products: MERGE icra olundu.")
else:
    df_bronze_to_silver_products.write.format("delta").mode("overwrite").save("s3a://silver/products")
    print("Products: ilkin Silver cedveli yaradildi.")
# tekrar datani bronzdan oxuyub silvere atan zaman bele, yeni parquet fayli yaransa da evvelki parquet fayli delta logda remove edilir.
# ister melumati update etsin, isterse de insert etsin her iki halda da datani basdan sona yeni yaratdigi parquet faylinda saxlayir ve evvelki parquet fayllari logda "remove" statusu alir.

print("silverden gelen data: (Products)")
print("----------------------------------------------------------------------------")
df_bronze_to_silver_products=spark.read.format("delta").load("s3a://silver/products")
df_bronze_to_silver_products.show(200, truncate=False)



"""********************* ORDERS DATA ************************"""
df_orders_bronze = spark.read.format("delta").load("s3a://bronze/orders").filter(f.col("processing_date") == processing_date)
print("(Orders) Bronze oxunduqdan sonra partition sayi:", df_orders_bronze.rdd.getNumPartitions())

df_orders_clean = df_orders_bronze\
    .withColumnRenamed("o_id", "order_id")\
    .withColumn("order_status", f.regexp_replace(f.lower(f.trim(f.col("status"))), "_lowercase", ""))\
    .withColumn("amount", f.when(f.col("amount") < 0, 0).otherwise(f.col("amount")))

window_spec = Window.partitionBy("order_id").orderBy(f.col("kafka_offset").desc(), f.col("kafka_timestamp").desc())
df_bronze_to_silver_orders = df_orders_clean \
    .withColumn("row_number", f.row_number().over(window_spec)) \
    .withColumn("ingestion_at", f.current_timestamp())\
    .filter(f.col("row_number") == 1).drop("row_number").drop("kafka_offset")
print("(Orders) Silvere yazilmadan evvel partition sayi:", df_bronze_to_silver_orders.rdd.getNumPartitions())

if DeltaTable.isDeltaTable(spark, "s3a://silver/orders"):
    target = DeltaTable.forPath(spark, "s3a://silver/orders")
    target.alias("t").merge(
        df_bronze_to_silver_orders.alias("s"), "t.order_id = s.order_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Orders: MERGE icra olundu.")
else:
    #df_bronze_to_silver_orders.coalesce(1).write.format("delta").mode("overwrite").save("s3a://silver/orders")
    df_bronze_to_silver_orders.write.format("delta").mode("overwrite").save("s3a://silver/orders")
    print("Orders: ilkin Silver cedveli yaradildi.")

print("silverden gelen data: (Orders)")
print("----------------------------------------------------------------------------")
df_bronze_to_silver_orders=spark.read.format("delta").load("s3a://silver/orders")
df_bronze_to_silver_orders.show(200, truncate=False)


spark.stop()