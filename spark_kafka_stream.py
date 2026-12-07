## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession

    spark = (
    SparkSession.builder
    .appName("KafkaSparkStreamingLab")
    .getOrCreate()
    
    )
    spark.sparkContext.setLogLevel("WARN")
    
    print("SparkSession created successfully!")
   

    # TODO 3: Define Kafka connection parameters

    kafka_bootstrap_servers = "kafka:29092"
    kafka_topic = "transactions"

    # TODO 4: Read data from Kafka as a streaming DataFrame

    kafka_df = (
        spark.readStream
     .  format("kafka")
    .   option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .   option("subscribe", kafka_topic)
    .   option("startingOffsets", "earliest")
    .   load()
    )

    # TODO 5: Inspect the schema
    kafka_df.printSchema()

    # TODO 6: Convert Kafka message values from bytes to string
    stream_df = kafka_df.select(
        col("value").cast("string").alias("message"),
        col("partition"),
        col("offset")
    )

    stream_df.printSchema()   


    # TODO 7: Apply a simple transformation
    filtered_df = stream_df.filter(
        col("message").contains("important")
    )  


    # TODO 8: Write the streaming output
    query = (
        filtered_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .start()
    )

    
    # TODO 9: Keep the streaming query running
    try:
        print("Streaming started", flush=True)
        time.sleep(30)

    finally:
    
    # TODO 10: Gracefully stop the Spark session
    
        print("Stopping query...", flush=True)

    if query.isActive:
            query.stop()

    print("Stopping Spark...", flush=True)
    spark.stop()

    print("Finished!", flush=True)


if __name__ == "__main__":
    main()
