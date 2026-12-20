import pyspark.pipelines as dp
from pyspark.sql.functions import *


# 1. sales per day (latest version of each order, from scd1)
@dp.materialized_view(name = "gold_daily_sales")
def gold_daily_sales():
    return (
        spark.read.table("orders_scd1")
        .groupBy("order_date")
        .agg(
            count("*").alias("total_orders"),
            round(sum(col("amount")), 2).alias("total_amount")
        )
    )


# 2. one row per customer
@dp.materialized_view(name = "gold_customer_summary")
def gold_customer_summary():
    return (
        spark.read.table("orders_scd1")
        .groupBy("customer_id")
        .agg(
            count("*").alias("total_orders"),
            round(sum(col("amount")), 2).alias("total_amount"),
            round(avg(col("amount")), 2).alias("avg_amount")
        )
    )


# 3. data quality per source system
@dp.materialized_view(name = "gold_quality_by_source")
def gold_quality_by_source():
    return (
        spark.read.table("bronze_orders")
        .groupBy("source_system")
        .agg(
            count("*").alias("total_records"),
            sum(when(col("is_quarantined"), 1).otherwise(0)).alias("quarantined_rows")
        )
        .withColumn("valid_rows", col("total_records") - col("quarantined_rows"))
        .withColumn(
            "quality_score_percentage",
            round(col("valid_rows") / col("total_records") * 100, 2)
        )
    )