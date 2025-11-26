from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from schemas import sales_event_schema


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "sales_events"


def main():
    # 1) SparkSession za streaming job
    spark = (
        SparkSession.builder
        .appName("StreamRawSalesEvents")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 2) Čitamo stream iz Kafka topica
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")  # kreće od novih poruka
        .load()
    )

    # 3) Kafka value je binary -> string -> JSON -> kolone
    json_stream = raw_stream.select(
        from_json(
            col("value").cast("string"),
            sales_event_schema
        ).alias("data")
    )

    events = json_stream.select("data.*")

    # 4) Ispisujemo evente u konzolu (append)
    query = (
        events.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 50)
        .start()
    )

    # 5) Čekamo da job radi dok ga ne prekineš (Ctrl+C)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
