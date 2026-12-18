import pyspark.pipelines as dp
from pyspark.sql.functions import *

# silver orders with cluster by column and with autocluster:
@dp.table(
    name = "silver_orders",
    cluster_by = ["order_id", "customer_id"],
    cluster_by_auto=True
)

def silver_orders():
    df = spark.readStream.table("valid_orders")
    return df