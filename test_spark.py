from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AtlasDataPlatform")
    .master("local[*]")
    .getOrCreate()
)

data = [
    (1, "tenant_001", 500),
    (2, "tenant_001", 300),
    (3, "tenant_002", 700),
]

df = spark.createDataFrame(
    data,
    ["order_id", "tenant_id", "amount"]
)

df.groupBy("tenant_id").sum("amount").show()

spark.stop()