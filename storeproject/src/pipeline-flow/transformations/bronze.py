from pyspark import pipelines as dp

path = "/Volumes/claudecatalog/default/raw/store/"

@dp.table(name="bronze.customers")
def source_customers():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{path}customers")
    )

@dp.table(name="bronze.products")
def source_products():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{path}products")
    )

@dp.table(name="bronze.stores")
def source_stores():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{path}stores")
    )

@dp.table(name="bronze.order_items")
def source_order_items():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{path}order_items")
    )