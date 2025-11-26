from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    sum as _sum,
    broadcast,
)

from schemas import sales_event_schema


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "sales_events"


def main():
    # 1) SparkSession za streaming KPI job
    spark = (
        SparkSession.builder
        .appName("StreamSalesKPIs")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 2) Učitamo dimenzije (static DataFrames) iz Parquet-a
    users_dim = spark.read.parquet("data/dim_users.parquet")
    products_dim = spark.read.parquet("data/dim_products.parquet")

    print("=== LOADED DIM USERS ===")
    users_dim.show(truncate=False)
    print("=== LOADED DIM PRODUCTS ===")
    products_dim.show(truncate=False)

    # 3) Čitamo stream iz Kafka topica
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # 4) Kafka value (binary) -> string -> JSON -> kolone
    json_stream = raw_stream.select(
        from_json(
            col("value").cast("string"),
            sales_event_schema
        ).alias("data")
    )

    events = json_stream.select("data.*")

    # 5) Enrichment: join sa dim_users i dim_products
    enriched = (
        events
        .join(broadcast(users_dim), on="user_id", how="left")
        .join(broadcast(products_dim), on="product_id", how="left")
    )

    # enriched sada ima kolone:
    # user_id, product_id, order_id, amount, event_time,
    # user_name, segment, region, product_name, category, list_price

    # 6) KPI #1: SALES PER MINUTE (ukupan revenue po minuti)
    sales_per_minute = (
        enriched
        .groupBy(
            window(col("event_time"), "1 minute")
        )
        .agg(
            _sum("amount").alias("total_revenue")
        )
        .orderBy("window")
    )

    # 7) KPI #2: REVENUE BY SEGMENT (5-min window)
    revenue_by_segment = (
        enriched
        .withWatermark("event_time", "10 minutes")  # tolerancija kašnjenja
        .groupBy(
            window(col("event_time"), "5 minutes"),
            col("segment"),
        )
        .agg(
            _sum("amount").alias("total_revenue")
        )
        .orderBy("window", col("total_revenue").desc())
    )

    # 8) Streaming query #1 – ispis SALES PER MINUTE
    query_sales_per_minute = (
    sales_per_minute.writeStream
        .outputMode("complete")       # FULL tabela svaki put (dozvoljava sort)
        .format("console")
        .option("truncate", "false")
        .option("numRows", 50)
        .queryName("sales_per_minute")
        .start()
)


    # 9) Streaming query #2 – ispis REVENUE BY SEGMENT
    query_revenue_by_segment = (
        revenue_by_segment.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 50)
        .queryName("revenue_by_segment")
        .start()
    )

    # 10) Čekamo da bilo koji stream ne krepa :)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
