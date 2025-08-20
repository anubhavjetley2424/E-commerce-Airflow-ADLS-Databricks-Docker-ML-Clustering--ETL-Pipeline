# Databricks notebook source

# ==== 1) Configure ADLS Gen2 OAuth (ABFS) ====
account = "adlsgenecommercepipeline"        # new storage account
container = "ecommercecontainer"           # container name

spark.conf.set(f"fs.azure.account.auth.type.{account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{account}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{account}.dfs.core.windows.net",
               dbutils.secrets.get(scope="azure-sp", key="client-id"))
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account}.dfs.core.windows.net",
               dbutils.secrets.get(scope="azure-sp", key="client-secret"))
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account}.dfs.core.windows.net",
               f"https://login.microsoftonline.com/{dbutils.secrets.get(scope='azure-sp', key='tenant-id')}/oauth2/token")

base_parquet = f"abfss://{container}@{account}.dfs.core.windows.net/ecommerce/outputs/"
delta_base   = f"abfss://{container}@{account}.dfs.core.windows.net/ecommerce/delta/"

# ==== 2) Read the Parquet outputs from Airflow ====
customers = spark.read.parquet(base_parquet + "customers.parquet")
products  = spark.read.parquet(base_parquet + "products.parquet")
dates     = spark.read.parquet(base_parquet + "dates.parquet")
sales     = spark.read.parquet(base_parquet + "sales.parquet")

# Optional: enforce types
from pyspark.sql.functions import col
sales = (sales
    .withColumn("Quantity", col("Quantity").cast("int"))
    .withColumn("UnitPrice", col("UnitPrice").cast("double"))
    .withColumn("CustomerID", col("CustomerID").cast("int"))
    .withColumn("date_id", col("date_id").cast("int"))
)

# ==== 3) Write Delta tables (overwrite = idempotent) ====
for df, name in [(customers, "dim_customer"),
                 (products, "dim_product"),
                 (dates, "dim_date"),
                 (sales, "fact_sales")]:
    path = delta_base + name
    df.write.format("delta").mode("overwrite").save(path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION '{path}'")

# ==== 4) Feature engineering for ML (customer aggregation) ====
from pyspark.sql.functions import sum as _sum

fact = spark.read.format("delta").load(delta_base + "fact_sales")
fact = fact.withColumn("TotalPrice", col("Quantity") * col("UnitPrice"))
fact = fact.filter((col("TotalPrice") > 0) & (col("CustomerID").isNotNull()))

cust_agg = (fact.groupBy("CustomerID")
    .agg(
        _sum("TotalPrice").alias("TotalSpent"),
        _sum("Quantity").alias("TotalQuantity")
    )
)

# ==== 5) KMeans clustering ====
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans

assembler = VectorAssembler(inputCols=["TotalSpent","TotalQuantity"], outputCol="features")
customer_features = assembler.transform(cust_agg).select("CustomerID", "features")

# Optional: Elbow method
cost = []
for k in range(2, 9):
    km = KMeans(k=k, seed=1, featuresCol="features")
    model = km.fit(customer_features)
    cost.append((k, model.summary.trainingCost))
display(spark.createDataFrame(cost, ["k","wssse"]))

# Choose k (example 5)
k = 5
model = KMeans(k=k, seed=1, featuresCol="features").fit(customer_features)
pred = model.transform(customer_features).select("CustomerID", "features", "prediction")

# Write clustering results as Delta (gold layer)
pred.write.format("delta").mode("overwrite").save(delta_base + "customer_clusters")
spark.sql(f"CREATE TABLE IF NOT EXISTS customer_clusters USING DELTA LOCATION '{delta_base}customer_clusters'")

display(pred.limit(20))
