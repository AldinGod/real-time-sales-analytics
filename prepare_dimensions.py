from pyspark.sql import SparkSession

def main():
    # 1) Kreiramo SparkSession (ulazna tačka za Spark)
    spark = (
        SparkSession.builder
        .appName("PrepareDimensions")
        .getOrCreate()
    )

    # 2) Users dimenzija (mala fake tabela)
    users_data = [
        (1, "Sarah",  "premium", "EU"),
        (2, "Jake",   "standard","EU"),
        (3, "Amir",   "premium", "US"),
        (4, "Elena",  "basic",   "US"),
        (5, "Marko",  "standard","EU"),
    ]

    # 3) Products dimenzija (mala fake tabela)
    products_data = [
        (101, "Protein Powder",   "supplements", 29.99),
        (102, "Vitamin D",        "supplements", 14.99),
        (103, "Omega 3",          "supplements", 19.99),
        (104, "Shaker Bottle",    "accessories",  9.99),
        (105, "Pre-Workout Drink","supplements", 24.99),
    ]

    # 4) Pretvaramo listu u Spark DataFrame
    users_df = spark.createDataFrame(
        users_data,
        "user_id INT, user_name STRING, segment STRING, region STRING"
    )

    products_df = spark.createDataFrame(
        products_data,
        "product_id INT, product_name STRING, category STRING, list_price DOUBLE"
    )

    # 5) Upisujemo u Parquet u folder "data/"
    users_df.write.mode("overwrite").parquet("data/dim_users.parquet")
    products_df.write.mode("overwrite").parquet("data/dim_products.parquet")

    print("✅ dim_users.parquet i dim_products.parquet kreirani u folderu data/")
    spark.stop()

if __name__ == "__main__":
    main()
