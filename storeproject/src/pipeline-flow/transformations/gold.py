from pyspark import pipelines as dp
from pyspark.sql import functions as F


from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="gold.one_big_table")
def one_big_table():

    df_customers = spark.read.table("silver.customers")
    df_stores = spark.read.table("silver.stores")
    df_products = spark.read.table("silver.products")
    df_order_items = spark.read.table("silver.order_items")

    df_final = (
        df_order_items
        .join(
            df_customers.select("customer_id", "customer_name", "city"),
            on="customer_id",
            how="left"
        )
        .join(
            df_stores.select("store_id", "store_name"),
            on="store_id",
            how="left"
        )
        .join(
            df_products.select("product_id", "product_name"),
            on="product_id",
            how="left"
        )
        .withColumn(
            "total_amount",
            F.col("quantity") * F.col("price") * (1 - F.col("discount"))
        )
        .select(
            "order_date",
            "customer_name",
            F.col("city").alias("customer_city"),
            "store_name",
            "product_name",
            "quantity",
            "price",
            "discount",
            "total_amount"
        )
    )

    return df_final







##----------------------------
@dp.materialized_view(name="gold.daily_sales")
def daily_sales():

    df_customers = spark.read.table("silver.customers")
    df_stores = spark.read.table("silver.stores")
    df_products = spark.read.table("silver.products")
    df_order_items = spark.read.table("silver.order_items")

    df_sales = (
        df_order_items
        .join(
            df_customers.select("customer_id", "customer_name"),
            on="customer_id",
            how="left"
        )
        .join(
            df_stores.select("store_id", "store_name"),
            on="store_id",
            how="left"
        )
        .join(
            df_products.select("product_id", "product_name"),
            on="product_id",
            how="left"
        )
        .withColumn(
            "total_amount",
            F.col("quantity") * F.col("price") * (1 - F.col("discount"))
        )
        .groupBy(
            "order_date",
            "customer_name",
            "store_name",
            "product_name"
        )
        .agg(
            F.sum("quantity").alias("total_quantity"),
            F.sum("total_amount").alias("total_sales")
        )
        .select(
            "order_date",
            "customer_name",
            "store_name",
            "product_name",
            "total_quantity",
            "total_sales"
        )
    )

    return df_sales