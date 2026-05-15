
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import *


@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.materialized_view(name="silver.customers")
def customer_silver():

    df = (
        spark.read.table("bronze.customers")
        .withColumn("customer_id", F.col("customer_id"))
        .withColumn("customer_name", F.trim(F.col("customer_name")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("registered_at", F.current_timestamp())
    )

    return df


@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("valid_price", "price IS NOT NULL AND price > 0")
@dp.materialized_view(name="silver.products")
def products_silver():

    df = (
        spark.read.table("bronze.products")
        .withColumn("product_id", F.col("product_id"))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("price", F.col("price").cast(DecimalType(10, 2)))
    )

    return df


@dp.expect_or_drop("valid_store_id", "store_id IS NOT NULL")
@dp.materialized_view(name="silver.stores")
def stores_silver():

    df = (
        spark.read.table("bronze.stores")
        .withColumn("store_name", F.trim(F.col("store_name")))
        .withColumn("city", F.trim(F.col("city")))
    )

    return df


@dp.expect_or_drop("valid_price", "price > 0")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.materialized_view(name="silver.order_items")
def order_items_silver():

    df = (
        spark.read.table("bronze.order_items")
        .withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
        .withColumn("price", F.col("price").cast(DecimalType(10, 2)))
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("discount", F.col("discount").cast(DecimalType(10, 2)))
    )

    return df

    