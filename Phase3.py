#!/usr/bin/env python
# coding: utf-8

# ## Phase3_Fabric_Architecture
# 
# New notebook

# In[1]:


# Welcome to your new notebook
# Type here in the cell editor to add code!
sales_df = spark.read.csv("Files/sales_data.csv", header=True, inferSchema=True)
customer_df = spark.read.csv("Files/customer_data.csv", header=True, inferSchema=True)
product_df = spark.read.csv("Files/product_data.csv", header=True, inferSchema=True)


# In[ ]:


from pyspark.sql.functions import col

clean_sales_df = sales_df.filter(
    (col("quantity") > 0) & (col("price") > 0)
)


# In[3]:


clean_sales_df.write.mode("overwrite").saveAsTable("silver_sales")
customer_df.write.mode("overwrite").saveAsTable("silver_customer")
product_df.write.mode("overwrite").saveAsTable("silver_product")


# In[4]:


sales = spark.read.table("silver_sales")
customers = spark.read.table("silver_customer")
products = spark.read.table("silver_product")


# In[5]:


from pyspark.sql.functions import col

gold_df = sales \
    .join(customers, "customer_id") \
    .join(products, "product_id")

gold_df = gold_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)


# In[6]:


gold_df.write.mode("overwrite").saveAsTable("gold_sales")


# In[7]:


# Simulating streaming ingestion

new_data = spark.read.csv("Files/sales_data.csv", header=True)
new_data.show()

