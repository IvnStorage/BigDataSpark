import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = SparkSession.builder.appName("build-star").getOrCreate()

    jdbc_url = "jdbc:postgresql://db:5432/lab2"
    jdbc_options = {
        "user": "student",
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }

    try:
        source = (
            spark.read.jdbc(jdbc_url, "public.mock_data", properties=jdbc_options)
            .withColumnRenamed("id", "source_id")
            .withColumn("sale_date", F.to_date("sale_date", "M/d/yyyy"))
            .cache()
        )

        dates = (
            source.select("sale_date")
            .distinct()
            .select(
                "sale_date",
                F.year("sale_date").alias("year"),
                F.month("sale_date").alias("month"),
                F.dayofmonth("sale_date").alias("day"),
            )
        )

        tables = {
            "dim_date": dates,
            "dim_customer": source.select(
                "customer_email",
                "customer_first_name",
                "customer_last_name",
                "customer_country",
            ).distinct(),
            "dim_seller": source.select(
                "seller_email",
                "seller_first_name",
                "seller_last_name",
                "seller_country",
            ).distinct(),
            "dim_store": source.select(
                "store_email",
                "store_name",
                "store_city",
                "store_country",
            ).distinct(),
            "dim_supplier": source.select(
                "supplier_email",
                "supplier_name",
                "supplier_city",
                "supplier_country",
            ).distinct(),
            "dim_product": source.select(
                "source_file",
                "source_id",
                "product_name",
                "product_category",
                "product_brand",
                F.col("product_price").cast("decimal(12,2)").alias("product_price"),
                F.col("product_rating").cast("decimal(3,1)").alias("product_rating"),
                F.col("product_reviews").cast("int").alias("product_reviews"),
            ),
            "fact_sale": source.select(
                "source_file",
                "source_id",
                "sale_date",
                "customer_email",
                "seller_email",
                "store_email",
                "supplier_email",
                F.col("sale_quantity").cast("int").alias("sale_quantity"),
                F.col("sale_total_price")
                .cast("decimal(12,2)")
                .alias("sale_total_price"),
            ),
        }

        for table_name, data in tables.items():
            data.write.jdbc(
                jdbc_url,
                f"public.{table_name}",
                mode="overwrite",
                properties=jdbc_options,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
