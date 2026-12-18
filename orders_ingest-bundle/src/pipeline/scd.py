import pyspark.pipelines as dp
from pyspark.sql.functions import *

dp.create_streaming_table("orders_scd1")

dp.create_auto_cdc_flow(
    target = "orders_scd1",
    source = "silver_orders",
    keys = ["order_id"],
    sequence_by= "order_date",
    # apply_as_deletes= "operation = 'DELETE'",
    except_column_list= ["source_system"],
    stored_as_scd_type= 1 
)


# createing the scd type 2:

dp.create_streaming_table("orders_scd2")

dp.create_auto_cdc_flow(
    target = "orders_scd2",
    source = "silver_orders",
    keys = ["order_id"],
    sequence_by= "order_date",
    # apply_as_deletes= "operation = 'DELETE'",
    except_column_list= ["source_system"],
    stored_as_scd_type= 2
)