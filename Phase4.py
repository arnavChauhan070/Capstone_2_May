#!/usr/bin/env python
# coding: utf-8

# ## Phase4_RealTime_Analytics
# 
# New notebook

# In[1]:


from pyspark.sql.types import StructType, IntegerType, StringType, DoubleType
from pyspark.sql.functions import col, sum
import time

schema = StructType() \
    .add("transaction_id", IntegerType()) \
    .add("customer_id", IntegerType()) \
    .add("product_id", StringType()) \
    .add("store_id", StringType()) \
    .add("quantity", IntegerType()) \
    .add("price", DoubleType()) \
    .add("timestamp", StringType())

stream_df = spark.readStream \
    .schema(schema) \
    .csv("Files/")

processed_stream = stream_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

agg_stream = processed_stream.groupBy("product_id").agg(
    sum("total_amount").alias("total_sales")
)

spike_df = agg_stream.filter(col("total_sales") > 3000)

query = spike_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

time.sleep(3)
query.stop()

