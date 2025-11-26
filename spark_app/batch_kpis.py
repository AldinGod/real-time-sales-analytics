from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, desc


def main():
    # 1) Pokrećemo SparkSession
    spark = (
        SparkSession.builder
        .appName("BatchKPIsDemo")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 2) Učitavamo dimenzijske tabele iz Parquet fajlova
    users_dim = spark.read.parquet("data/dim_users.parquet")
    products_dim = spark.read.parquet("data/dim_products.parquet")

    print("=== USERS DIMENZIJA ===")
    users_dim.show(truncate=False)

    print("=== PRODUCTS DIMENZIJA ===")
    products_dim.show(truncate=False)

    # 3) Napravimo mali fake "sales" DataFrame (kao da su stigli event-i)
    now = datetime.utcnow()

    sales_data = [
        ("ORD-1", 1, 101, 29.99, now - timedelta(minutes=5)),
        ("ORD-2", 2, 102, 14.99, now - timedelta(minutes=4)),
        ("ORD-3", 3, 101, 29.99, now - timedelta(minutes=3)),
        ("ORD-4", 4, 104, 9.99,  now - timedelta(minutes=2)),
        ("ORD-5", 5, 105, 24.99, now - timedelta(minutes=1)),
        ("ORD-6", 1, 103, 19.99, now),
    ]

    sales_df = spark.createDataFrame(
        sales_data,
        "order_id STRING, user_id INT, product_id INT, amount DOUBLE, event_time TIMESTAMP"
    )

    print("=== RAW SALES (FAKE PODACI) ===")
    sales_df.show(truncate=False)

    # 4) Enrichment: joinamo sales sa users i products
    enriched = (
        sales_df
        .join(users_dim, on="user_id", how="left")
        .join(products_dim, on="product_id", how="left")
    )

    print("=== ENRICHED SALES (SA SEGMENT + REGION + PRODUCT NAME) ===")
    enriched.show(truncate=False)

    # 5) KPI #1: ukupni revenue po user segmentu
    revenue_by_segment = (
        enriched
        .groupBy("segment")
        .agg(
            _sum("amount").alias("total_revenue")
        )
        .orderBy(desc("total_revenue"))
    )

    print("=== KPI: REVENUE BY SEGMENT ===")
    revenue_by_segment.show(truncate=False)

    # 6) KPI #2: top proizvodi po revenue
    revenue_by_product = (
        enriched
        .groupBy("product_id", "product_name")
        .agg(
            _sum("amount").alias("total_revenue")
        )
        .orderBy(desc("total_revenue"))
    )

    print("=== KPI: TOP PRODUCTS BY REVENUE ===")
    revenue_by_product.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
