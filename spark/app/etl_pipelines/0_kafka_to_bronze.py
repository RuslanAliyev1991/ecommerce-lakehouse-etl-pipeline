import spark_session, os, argparse
from pyspark.sql import functions as f
from pyspark.sql import types as t

#os.environ['SPARK_LOCAL_IP'] = '192.168.10.167'
#.option("url", "jdbc:postgresql://source.local:5433/source_db")

parser = argparse.ArgumentParser()
parser.add_argument("--processing_date")
args = parser.parse_args()
processing_date=args.processing_date 
processing_date=processing_date.split(" ")[0]

spark = spark_session.create_spark_session("kafka_to_bronze")
def readStream_kafka_topic(topic_name):
    return (
        spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka-1:9092,kafka-2:9092") \
        .option("subscribe", topic_name) \
        .option("startingOffsets", "earliest") \
        .load()
    )

""" USERS """
users_schema = t.StructType([
    t.StructField("id", t.StringType(), True),
    t.StructField("full_name", t.StringType(), True),
    t.StructField("email", t.StringType(), True),
    t.StructField("phone", t.StringType(), True),
    t.StructField("created_at", t.TimestampType(), True)
])
users_stream_df = readStream_kafka_topic("users_topic")

def write_users_to_bronze(batch_df, batch_id):
    if batch_df.count() > 0:
        print("(Kafka) Users ucun gelen partition sayi:", batch_df.rdd.getNumPartitions())
        df_users_bronze = batch_df \
            .selectExpr("CAST(value AS STRING) as json_string", "offset as kafka_offset", "timestamp as kafka_timestamp") \
            .select(f.from_json(f.col("json_string"), users_schema).alias("data"), "kafka_offset", "kafka_timestamp")\
            .select("data.*", "kafka_offset", "kafka_timestamp")\
            .withColumn("ingestion_at", f.current_timestamp())\
            .withColumn("ingestion_date", f.to_date("ingestion_at"))\
            .withColumn("processing_date", f.to_date(f.lit(processing_date)))
        print("(Bronze) Users ucun gelen partition sayi:", df_users_bronze.rdd.getNumPartitions())
        df_users_bronze.write.partitionBy("processing_date").format("delta").mode("append").save("s3a://bronze/users")

query_users = users_stream_df.writeStream \
    .foreachBatch(write_users_to_bronze) \
    .option("checkpointLocation", "s3a://bronze/users/_checkpoints") \
    .trigger(once=True) \
    .start()


""" PRODUCTS """
products_schema = t.StructType([
    t.StructField("p_id", t.StringType(), True),
    t.StructField("p_name", t.StringType(), True),
    t.StructField("categories", t.StringType(), True),
    t.StructField("price", t.DecimalType(10, 2), True),
    t.StructField("created_at", t.TimestampType(), True)
])

products_stream_df = readStream_kafka_topic("products_topic")

def write_products_to_bronze(batch_df, batch_id):
    if batch_df.count() > 0:
        print("(Kafka) Products ucun gelen partition sayi:", batch_df.rdd.getNumPartitions())
        df_products_bronze = batch_df \
            .withColumn("json_string", f.col("value").cast("string")) \
            .withColumn("data", f.from_json(f.col("json_string"), products_schema)) \
            .withColumn("kafka_offset", f.col("offset")) \
            .withColumn("kafka_timestamp", f.col("timestamp")) \
            .select("data.*", "kafka_offset", "kafka_timestamp") \
            .withColumn("ingestion_at", f.current_timestamp()) \
            .withColumn("ingestion_date", f.to_date("ingestion_at"))\
            .withColumn("processing_date", f.to_date(f.lit(processing_date)))
        print("(Bronze) Products ucun gelen partition sayi:", df_products_bronze.rdd.getNumPartitions())
        df_products_bronze.write.partitionBy("processing_date").format("delta").mode("append").save("s3a://bronze/products")
query_products = products_stream_df.writeStream \
    .foreachBatch(write_products_to_bronze) \
    .option("checkpointLocation", "s3a://bronze/products/_checkpoints") \
    .trigger(once=True) \
    .start()



""" ORDERS """
orders_schema = t.StructType([
    t.StructField("o_id", t.StringType(), True),
    t.StructField("u_id", t.StringType(), True),
    t.StructField("p_id", t.StringType(), True),
    t.StructField("qty", t.IntegerType(), True),
    t.StructField("amount", t.DecimalType(10, 2), True),
    t.StructField("status", t.StringType(), True),
    t.StructField("c_at", t.TimestampType(), True),
    t.StructField("u_at", t.TimestampType(), True)
])
orders_stream_df = readStream_kafka_topic("orders_topic")

def write_orders_to_bronze(batch_df, batch_id):
    if batch_df.count() > 0:
        print("(Kafka) Orders ucun gelen partition sayi:", batch_df.rdd.getNumPartitions())
        df_orders_bronze = batch_df \
            .selectExpr("CAST(value AS STRING) as json_string", "offset as kafka_offset", "timestamp as kafka_timestamp") \
            .select(f.from_json(f.col("json_string"), orders_schema).alias("data"), "kafka_offset", "kafka_timestamp")\
            .select("data.*", "kafka_offset", "kafka_timestamp")\
            .withColumn("ingestion_at", f.current_timestamp())\
            .withColumn("ingestion_date", f.to_date("ingestion_at"))\
            .withColumn("processing_date", f.to_date(f.lit(processing_date)))
        print("(Bronze) Orders ucun gelen partition sayi:", df_orders_bronze.rdd.getNumPartitions())
        df_orders_bronze.write.partitionBy("processing_date").format("delta").mode("append").save("s3a://bronze/orders")

query_orders = orders_stream_df.writeStream\
    .foreachBatch(write_orders_to_bronze)\
    .option("checkpointLocation", "s3a://bronze/orders/_checkpoints")\
    .trigger(once=True)\
    .start()


query_users.awaitTermination()
query_products.awaitTermination()
query_orders.awaitTermination()
spark.stop()

