import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType


logging.basicConfig(level=logging.INFO)

def init_spark_conn():
    try:
        conn = (SparkSession.builder
                .appName("SparkDataStreaming")
                .config("spark.jars.packages",
                        "com.datastax.spark:spark-cassandra-connector_2.13:3.4.1,"
                        "org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1")
                .config("spark.cassandra.connection.host", "localhost")
                .getOrCreate())
        logging.info("Spark connection established")
        return conn
    except Exception as e:
        logging.error(f"Could not initialize Spark: {e}")
        return None

def init_kafka_conn(spark_conn):
    try:
        spark_df = (spark_conn.readStream
                    .format("kafka")
                    .option("kafka.bootstrap.servers", "localhost:9092")
                    .option("subscribe", "users_created")
                    .option("startingOffsets", "earliest")
                    .load())
        logging.info("Connected to Kafka topic: users_created")
        return spark_df
    except Exception as e:
        logging.error(f"Kafka stream error: {e}")
        return None

schema = StructType([
    StructField("id", StringType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("gender", StringType()),
    StructField("address", StringType()),
    StructField("post_code", StringType()),
    StructField("email", StringType()),
    StructField("username", StringType()),
    StructField("dob", StringType()),
    StructField("registered_date", StringType()),
    StructField("phone", StringType()),
    StructField("picture", StringType())
])

if __name__ == "__main__":
    spark_conn = init_spark_conn()
    if not spark_conn:
        exit(1)

    spark_df = init_kafka_conn(spark_conn)
    if not spark_df:
        exit(1)

    selection_df = (spark_df
        .select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*"))

    streaming_query = (selection_df.writeStream
                       .format("org.apache.spark.sql.cassandra")
                       .option("checkpointLocation", "/tmp/checkpoint")
                       .option("keyspace", "spark_streams")
                       .option("table", "created_users")
                       .start())

    logging.info("Streaming started. Writing to Cassandra...")

    streaming_query.awaitTermination()
