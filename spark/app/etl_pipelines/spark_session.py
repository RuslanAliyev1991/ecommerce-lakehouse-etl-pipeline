# spark_session.py
from pyspark.sql import SparkSession

def create_spark_session(app_name):
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("spark://spark-master:7077") \
        .config("spark.jars", 
                "/opt/airflow/spark_app/jar_files/jars/org.postgresql_postgresql-42.6.0.jar, "
                "/opt/airflow/spark_app/jar_files/jars/io.delta_delta-spark_2.12-3.2.0.jar, "
                "/opt/airflow/spark_app/jar_files/jars/io.delta_delta-storage-3.2.0.jar, "
                "/opt/airflow/spark_app/jar_files/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar, "
                "/opt/airflow/spark_app/jar_files/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,"
                "/opt/airflow/spark_app/jar_files/jars/org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.0.jar,"
                "/opt/airflow/spark_app/jar_files/jars/org.apache.kafka_kafka-clients-3.4.1.jar,"
                "/opt/airflow/spark_app/jar_files/jars/org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.0.jar,"
                "/opt/airflow/spark_app/jar_files/jars/org.apache.commons_commons-pool2-2.11.1.jar")\
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    #  .config("spark.jars.packages", 
    #             "io.delta:delta-spark_2.12:3.2.0,"
    #             "io.delta:delta-storage-3.2.0,"
    #             "org.apache.hadoop:hadoop-aws:3.3.4,"
    #             "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    #             "org.postgresql:postgresql:42.6.0")\
        
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    #hconf.set("fs.s3a.endpoint", "http://minio.local:9000")
    hconf.set("fs.s3a.endpoint", "http://minio:9000")
    hconf.set("fs.s3a.access.key", "matrix")
    hconf.set("fs.s3a.secret.key", "matrix123")
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.connection.ssl.enabled", "false")
    hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    return spark