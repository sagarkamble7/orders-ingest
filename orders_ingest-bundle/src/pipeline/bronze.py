import pyspark.pipelines as dp
from pyspark.sql.functions import *

# BASEPATH = "/Volumes/sdp_demo/raw/landing/source_files"
# comes from the pipeline configuration (set in orders_pipeline.yml)
BASEPATH = spark.conf.get("volume_base")

# SOURCES = {
#     "erp": "https://drive.google.com/drive/folders/1oEO8I3J1kg9DJCSfHPZ4Q8ERv1M8Hwig?usp=drive_link",
#     "crm": "https://drive.google.com/drive/folders/1vf6C8_zHU25-CwMy6F5koiErkkSoyR-m?usp=drive_link",
#     "pos": "https://drive.google.com/drive/folders/18cL5eGqwz0z4w5iXfQ6rfNz9jGFlLIXA?usp=drive_link",
# }


# ------------------------------------------------------------
# 1. DATA QUALITY RULES
# Rules describe GOOD data. Everything is read as a string, so we use try_cast.
# try_cast gives NULL instead of failing when a value is not a valid number or date.
# ------------------------------------------------------------

RULES = {
    "order_id_is_positive_integer":    "try_cast(order_id AS INT) > 0",
    "customer_id_is_positive_integer": "try_cast(customer_id AS INT) > 0",
    "amount_is_positive_number":       "try_cast(amount AS DOUBLE) > 0",
    "amount_within_limit":             "try_cast(amount AS DOUBLE) <= 1000000",
    "order_date_is_valid_date":        "try_cast(order_date AS DATE) IS NOT NULL",
    "order_date_in_range":             "try_cast(order_date AS DATE) BETWEEN DATE'2020-01-01' AND current_date()",
}

# What to do when each rule fails (added to every quarantined row)
REMEDIATION = {
    "order_id_is_positive_integer":    "Fix order_id in the source file: it must be a whole number above 0",
    "customer_id_is_positive_integer": "Fix customer_id in the source file: it must be a whole number above 0",
    "amount_is_positive_number":       "Fix amount: it must be a number above 0 (it is missing, text, or negative)",
    "amount_within_limit":             "Check amount: it is above 1,000,000, confirm it with the source team",
    "order_date_is_valid_date":        "Fix order_date: use the format YYYY-MM-DD",
    "order_date_in_range":             "Check order_date: it must be between 2020-01-01 and today",
}


# ------------------------------------------------------------
# 2. READ A SOURCE FOLDER (string strategy + schema evolution)
# No schema in code, so new columns in the files come in automatically.
# To type a NEW business column, uncomment the schemaHints line and add it.
# ------------------------------------------------------------

def read_source(folder):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")             # string strategy
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # new columns come in automatically
        # .option("cloudFiles.schemaHints", "discount DOUBLE, region STRING")
        .load(f"{BASEPATH}/{folder}/")
        # .option("databricks.connection", "google_drive")
        # .load(SOURCES[folder])
        .withColumn("source_system", lit(folder.upper()))
        .withColumn("source_file", col("_metadata.file_path"))
        # .withColumn("file_modified_at", col("_metadata.file_modification_time"))
    )


# ------------------------------------------------------------
# 3. QUARANTINE FLAGS (inverse logic)
# quarantine condition = NOT(rule1 AND rule2 AND ...)
# coalesce(rule, false) makes a NULL result count as a failure,
# so no row can fall out of both valid and quarantine.
# ------------------------------------------------------------

def add_quality_flags(df):
    quarantine_condition = "NOT(" + " AND ".join(
        f"coalesce(({rule}), false)" for rule in RULES.values()
    ) + ")"

    # name of every rule this row failed
    failed_rules = [
        when(~coalesce(expr(rule), lit(False)), lit(name))
        for name, rule in RULES.items()
    ]

    return (
        df.withColumn("is_quarantined", expr(quarantine_condition))
          .withColumn("quarantine_reason",
                      when(col("is_quarantined"), concat_ws(", ", *failed_rules)))
    )


# ------------------------------------------------------------
# 4. BRONZE TABLE: holds EVERY row, good and bad
# No schema here on purpose, so it can evolve.
# ------------------------------------------------------------

dp.create_streaming_table(
    name = "bronze_orders",
    partition_cols = ["is_quarantined"],
    table_properties = {
        "quality.layer": "bronze",
        "quality.pattern": "inverse_logic"
    }
)

@dp.append_flow(target = "bronze_orders")
def erp_orders():
    return add_quality_flags(read_source("erp"))

@dp.append_flow(target = "bronze_orders")
def crm_orders():
    return add_quality_flags(read_source("crm"))

@dp.append_flow(target = "bronze_orders")
def pos_orders():
    return add_quality_flags(read_source("pos"))


# ------------------------------------------------------------
# 5. VALID TABLE: rows with is_quarantined = false, cast to real types
# expect_all_or_drop records the pass metrics in the event log.
# It drops nothing here, because these rows already passed.
# ------------------------------------------------------------

@dp.table(
    name = "valid_orders",
    table_properties = {
        "quality.layer": "bronze",
        "quality.pattern": "inverse_logic"
    }
)
@dp.expect_all_or_drop(RULES)
def valid_orders():
    return (
        spark.readStream.table("bronze_orders")
        .filter("is_quarantined = false")
        .drop("is_quarantined", "quarantine_reason")
        .withColumn("order_id", col("order_id").cast("int"))
        .withColumn("customer_id", col("customer_id").cast("int"))
        .withColumn("amount", col("amount").cast("double"))
        .withColumn("order_date", col("order_date").cast("date"))
    )


# ------------------------------------------------------------
# 6. QUARANTINE TABLE: rows with is_quarantined = true
# Adds the failure analysis: failed rules + what to do to fix them.
# ------------------------------------------------------------

@dp.table(
    name = "quarantine_orders",
    table_properties = {
        "quality.layer": "bronze",
        "quality.pattern": "inverse_logic"
    }
)
def quarantine_orders():
    fixes = [
        when(col("quarantine_reason").contains(rule), lit(fix))
        for rule, fix in REMEDIATION.items()
    ]
    return (
        spark.readStream.table("bronze_orders")
        .filter("is_quarantined = true")
        .withColumn("remediation", concat_ws("; ", *fixes))
        .withColumn("quarantined_at", current_timestamp())
    )


# ------------------------------------------------------------
# 7. ZERO DATA LOSS CHECK + PIPELINE SCORE
# expect_or_fail stops the pipeline if bronze != valid + quarantine.
# score = valid rows / bronze rows * 100
# ------------------------------------------------------------

@dp.materialized_view(name = "dq_pipeline_score")
@dp.expect_or_fail("zero_data_loss", "bronze_rows = valid_rows + quarantine_rows")
def dq_pipeline_score():
    bronze = spark.read.table("bronze_orders").agg(count("*").alias("bronze_rows"))
    valid = spark.read.table("valid_orders").agg(count("*").alias("valid_rows"))
    quarantine = spark.read.table("quarantine_orders").agg(count("*").alias("quarantine_rows"))
    return (
        bronze.crossJoin(valid).crossJoin(quarantine)
        .withColumn(
            "pipeline_score_pct",
            when(col("bronze_rows") > 0,
                 round(col("valid_rows") / col("bronze_rows") * 100, 2))
        )
        .withColumn("calculated_at", current_timestamp())
    )


# How many rows failed each rule
@dp.materialized_view(name = "dq_rule_failures")
def dq_rule_failures():
    return (
        spark.read.table("quarantine_orders")
        .select(explode(split("quarantine_reason", ", ")).alias("failed_rule"))
        .groupBy("failed_rule")
        .agg(count("*").alias("failed_rows"))
    )