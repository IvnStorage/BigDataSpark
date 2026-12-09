import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

PRODUCT_COLUMNS = """
    row_type String,
    product_category String,
    product_name Nullable(String),
    product_brand Nullable(String),
    units UInt64,
    revenue Decimal(18, 2),
    avg_rating Nullable(Decimal(6, 3)),
    review_count Nullable(UInt64),
    sales_rank Nullable(UInt32)
"""


def clickhouse(sql):
    request = Request(
        "http://clickhouse:8123/?database=lab2&wait_end_of_query=1",
        data=sql.encode("utf-8"),
        headers={
            "X-ClickHouse-User": "student",
            "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
        },
    )
    try:
        with urlopen(request, timeout=60) as response:
            return response.read().decode("utf-8")
    except HTTPError as error:
        raise RuntimeError(error.read().decode("utf-8")) from error


def publish_report(table, columns, order_by, data):
    staging = f"{table}_new_{uuid4().hex}"
    clickhouse(f"""
        CREATE TABLE IF NOT EXISTS {table} ({columns})
        ENGINE = MergeTree ORDER BY ({order_by})
    """)
    clickhouse(f"CREATE TABLE {staging} AS {table}")

    try:
        rows = data.toJSON().collect()
        if rows:
            clickhouse(f"INSERT INTO {staging} FORMAT JSONEachRow\n" + "\n".join(rows))
        clickhouse(f"EXCHANGE TABLES {table} AND {staging}")
    finally:
        clickhouse(f"DROP TABLE IF EXISTS {staging}")


def product_sales(sales):
    by_product = sales.groupBy("product_category", "product_name", "product_brand").agg(
        F.sum("sale_quantity").alias("units"),
        F.sum("sale_total_price").alias("revenue"),
        F.round(F.avg("product_rating"), 3).alias("avg_rating"),
        F.sum("product_reviews").alias("review_count"),
    )

    ranking = Window.orderBy(
        F.desc("units"), "product_name", "product_category", "product_brand"
    )
    by_product = by_product.withColumn(
        "sales_rank", F.row_number().over(ranking)
    ).withColumn("row_type", F.lit("product"))

    by_category = (
        sales.groupBy("product_category")
        .agg(
            F.sum("sale_quantity").alias("units"),
            F.sum("sale_total_price").alias("revenue"),
        )
        .withColumn("row_type", F.lit("category"))
    )
    return by_product.unionByName(by_category, allowMissingColumns=True)


CUSTOMER_COLUMNS = """
    row_type String,
    customer_country String,
    customer_email Nullable(String),
    customer_first_name Nullable(String),
    customer_last_name Nullable(String),
    orders UInt64,
    revenue Decimal(18, 2),
    avg_check Nullable(Decimal(18, 2)),
    customer_count Nullable(UInt64),
    in_top_10 Nullable(UInt8)
"""


def customer_sales(fact, customer):
    customers = (
        fact.join(customer, "customer_email")
        .groupBy(
            "customer_email",
            "customer_first_name",
            "customer_last_name",
            "customer_country",
        )
        .agg(
            F.count("*").alias("orders"),
            F.sum("sale_total_price").alias("revenue"),
            F.round(F.avg("sale_total_price"), 2).alias("avg_check"),
        )
    )

    top_customers = (
        customers.orderBy(F.desc("revenue"), "customer_email")
        .limit(10)
        .select("customer_email", F.lit(1).alias("in_top_10"))
    )
    by_customer = (
        customers.join(top_customers, "customer_email", "left")
        .fillna(0, subset=["in_top_10"])
        .withColumn("row_type", F.lit("customer"))
    )
    by_country = (
        customers.groupBy("customer_country")
        .agg(
            F.count("*").alias("customer_count"),
            F.sum("orders").alias("orders"),
            F.sum("revenue").alias("revenue"),
        )
        .withColumn("row_type", F.lit("country"))
    )
    return by_customer.unionByName(by_country, allowMissingColumns=True)


TIME_COLUMNS = """
    period_type String,
    period_start Date,
    orders UInt64,
    units UInt64,
    revenue Decimal(18, 2),
    avg_order_value Nullable(Decimal(18, 2)),
    previous_revenue Nullable(Decimal(18, 2)),
    revenue_change Nullable(Decimal(18, 2))
"""


def time_sales(fact, calendar):
    sales = fact.join(calendar.select("sale_date", "year", "month"), "sale_date")
    totals = [
        F.count("*").alias("orders"),
        F.sum("sale_quantity").alias("units"),
        F.sum("sale_total_price").alias("revenue"),
    ]

    monthly = sales.groupBy(
        F.make_date("year", "month", F.lit(1)).alias("period_start")
    ).agg(
        *totals,
        F.round(F.avg("sale_total_price"), 2).alias("avg_order_value"),
    )

    previous = monthly.select(
        F.add_months("period_start", 1).alias("period_start"),
        F.col("revenue").alias("previous_revenue"),
    )
    by_month = (
        monthly.join(previous, "period_start", "left")
        .withColumn("revenue_change", F.col("revenue") - F.col("previous_revenue"))
        .withColumn("period_type", F.lit("month"))
    )
    by_year = (
        sales.groupBy(F.make_date("year", F.lit(1), F.lit(1)).alias("period_start"))
        .agg(*totals)
        .withColumn("period_type", F.lit("year"))
    )
    return by_month.unionByName(by_year, allowMissingColumns=True)


STORE_COLUMNS = """
    row_type String,
    store_country String,
    store_city Nullable(String),
    store_email Nullable(String),
    store_name Nullable(String),
    orders UInt64,
    units UInt64,
    revenue Decimal(18, 2),
    avg_check Nullable(Decimal(18, 2)),
    in_top_5 Nullable(UInt8)
"""


def store_sales(fact, store):
    sales = fact.join(store, "store_email")
    totals = [
        F.count("*").alias("orders"),
        F.sum("sale_quantity").alias("units"),
        F.sum("sale_total_price").alias("revenue"),
    ]

    stores = sales.groupBy(
        "store_email", "store_name", "store_city", "store_country"
    ).agg(
        *totals,
        F.round(F.avg("sale_total_price"), 2).alias("avg_check"),
    )
    top_stores = (
        stores.orderBy(F.desc("revenue"), "store_email")
        .limit(5)
        .select("store_email", F.lit(1).alias("in_top_5"))
    )
    by_store = (
        stores.join(top_stores, "store_email", "left")
        .fillna(0, subset=["in_top_5"])
        .withColumn("row_type", F.lit("store"))
    )
    by_city = (
        sales.groupBy("store_country", "store_city")
        .agg(*totals)
        .withColumn("row_type", F.lit("city"))
    )
    by_country = (
        sales.groupBy("store_country")
        .agg(*totals)
        .withColumn("row_type", F.lit("country"))
    )

    return by_store.unionByName(by_city, allowMissingColumns=True).unionByName(
        by_country, allowMissingColumns=True
    )


SUPPLIER_COLUMNS = """
    row_type String,
    supplier_country String,
    supplier_email Nullable(String),
    supplier_name Nullable(String),
    orders UInt64,
    units UInt64,
    revenue Decimal(18, 2),
    avg_product_price Nullable(Decimal(18, 2)),
    in_top_5 Nullable(UInt8)
"""


def supplier_sales(fact, supplier, product):
    prices = product.select("source_file", "source_id", "product_price")
    sales = fact.join(supplier, "supplier_email").join(
        prices, ["source_file", "source_id"]
    )
    totals = [
        F.count("*").alias("orders"),
        F.sum("sale_quantity").alias("units"),
        F.sum("sale_total_price").alias("revenue"),
    ]

    suppliers = sales.groupBy(
        "supplier_email", "supplier_name", "supplier_country"
    ).agg(
        *totals,
        F.round(F.avg("product_price"), 2).alias("avg_product_price"),
    )
    top_suppliers = (
        suppliers.orderBy(F.desc("revenue"), "supplier_email")
        .limit(5)
        .select("supplier_email", F.lit(1).alias("in_top_5"))
    )
    by_supplier = (
        suppliers.join(top_suppliers, "supplier_email", "left")
        .fillna(0, subset=["in_top_5"])
        .withColumn("row_type", F.lit("supplier"))
    )
    by_country = (
        sales.groupBy("supplier_country")
        .agg(*totals)
        .withColumn("row_type", F.lit("country"))
    )

    return by_supplier.unionByName(by_country, allowMissingColumns=True)


QUALITY_COLUMNS = """
    row_type String,
    product_category Nullable(String),
    product_name Nullable(String),
    product_brand Nullable(String),
    units Nullable(UInt64),
    avg_rating Nullable(Decimal(6, 3)),
    review_count Nullable(UInt64),
    is_highest_rated Nullable(UInt8),
    is_lowest_rated Nullable(UInt8),
    has_most_reviews Nullable(UInt8),
    rating_sales_corr Nullable(Float64)
"""


def product_quality(fact, product):
    sales = fact.select("source_file", "source_id", "sale_quantity").join(
        product, ["source_file", "source_id"]
    )
    quality = sales.groupBy("product_category", "product_name", "product_brand").agg(
        F.sum("sale_quantity").alias("units"),
        F.avg("product_rating").alias("avg_rating"),
        F.sum("product_reviews").alias("review_count"),
    )

    stats = quality.agg(
        F.max("avg_rating").alias("highest_rating"),
        F.min("avg_rating").alias("lowest_rating"),
        F.max("review_count").alias("most_reviews"),
        F.corr("avg_rating", "units").alias("rating_sales_corr"),
    )
    products = (
        quality.crossJoin(
            stats.select("highest_rating", "lowest_rating", "most_reviews")
        )
        .withColumn(
            "is_highest_rated",
            (F.col("avg_rating") == F.col("highest_rating")).cast("int"),
        )
        .withColumn(
            "is_lowest_rated",
            (F.col("avg_rating") == F.col("lowest_rating")).cast("int"),
        )
        .withColumn(
            "has_most_reviews",
            (F.col("review_count") == F.col("most_reviews")).cast("int"),
        )
        .withColumn("avg_rating", F.round("avg_rating", 3))
        .drop("highest_rating", "lowest_rating", "most_reviews")
        .withColumn("row_type", F.lit("product"))
    )
    summary = stats.select(
        F.when(~F.isnan("rating_sales_corr"), F.col("rating_sales_corr")).alias(
            "rating_sales_corr"
        ),
        F.lit("summary").alias("row_type"),
    )
    return products.unionByName(summary, allowMissingColumns=True)


def main():
    spark = SparkSession.builder.appName("build-marts").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    url = "jdbc:postgresql://db:5432/lab2"
    options = {
        "user": "student",
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }

    try:
        fact = spark.read.jdbc(url, "public.fact_sale", properties=options)
        product = spark.read.jdbc(url, "public.dim_product", properties=options)
        sales = fact.join(product, ["source_file", "source_id"])

        publish_report(
            "mart_product_sales",
            PRODUCT_COLUMNS,
            "row_type, product_category",
            product_sales(sales),
        )

        customer = spark.read.jdbc(url, "public.dim_customer", properties=options)
        publish_report(
            "mart_customer_sales",
            CUSTOMER_COLUMNS,
            "row_type, customer_country",
            customer_sales(fact, customer),
        )

        calendar = spark.read.jdbc(url, "public.dim_date", properties=options)
        publish_report(
            "mart_time_sales",
            TIME_COLUMNS,
            "period_type, period_start",
            time_sales(fact, calendar),
        )

        store = spark.read.jdbc(url, "public.dim_store", properties=options)
        publish_report(
            "mart_store_sales",
            STORE_COLUMNS,
            "row_type, store_country",
            store_sales(fact, store),
        )

        supplier = spark.read.jdbc(url, "public.dim_supplier", properties=options)
        publish_report(
            "mart_supplier_sales",
            SUPPLIER_COLUMNS,
            "row_type, supplier_country",
            supplier_sales(fact, supplier, product),
        )

        publish_report(
            "mart_product_quality",
            QUALITY_COLUMNS,
            "row_type",
            product_quality(fact, product),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
