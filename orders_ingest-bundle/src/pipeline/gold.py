import pyspark.pipelines as dp
from pyspark.sql.functions import *

# sales per day(latest version for each order only, from scd1)

@dp.materialized_view(name = "gold_daily_sales")
def gold_daily_sales():
    df = spark.readStream.table("orders_scd1")\
                .groupBy("order_date")\
                    .agg(count("*").alias("total_orders"),
                         round(sum(col("amount"), 2).alias("total_amount")))
                    
# one order per customer:
@dp.materialized_view(name="gold_customer_summary")
def gold_customer_summary():
    df = spark.readStream.table("orders_scd1")\
                .groupBy(col("customer_id"))\
                    .agg(
                        count("*").alias("total_orders"),
                        round(sum(col("amount")), 2).alias("total_amount"),
                        round(avg(col("amount")), 2).alias("avg_amount")
                    )

# data quality per source system:
@dp.materialized_view(name = "gold_quality_by_source")
def gold_quality_by_source():
    df = spark.readStream.table("bronze_orders")\
                .groupBy(col("source_system"))\
                .agg(
                    count("*").alias("total_records"),
                    sum(
                        when(col("is_quarantined"), 1).otherwise(0).alias("quarantined_rows")
                    )
                .withColumn("valid_rows", col("total_records") - col("quarantined_rows"))\
                .withColumn("quality_score_percentage", col("valid_rows") / col("total_records") * 100)
                    )
