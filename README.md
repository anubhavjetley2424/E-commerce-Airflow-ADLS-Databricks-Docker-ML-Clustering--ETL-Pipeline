## **Ecommerce MLOps End-End ETL Data Pipeling Using Kaggle Data, Airflow, Docker, Azure ADLS Gen 2 Storage, Databricks with PySpark and PySpark ML (KMeans, VectorAssembler)**

Architecture: 

<img width="1090" height="1054" alt="image" src="https://github.com/user-attachments/assets/3fc7976d-ae02-46a9-83d9-3eb11f7c6c22" />

Star Schema: 

<img width="1394" height="642" alt="image" src="https://github.com/user-attachments/assets/94760bc6-246b-4fc5-b6d7-1deb9762374f" />


Notebook actions: Configures ADLS OAuth; reads Parquet files (customers, products, dates, sales) from Airflow; writes as Delta tables; aggregates sales per customer (TotalSpent, TotalQuantity); performs KMeans clustering on customers; saves clusters.
Prediction: Unsupervised cluster assignment (0-4) for customers based on TotalSpent and TotalQuantity.
Saved: Delta table at abfss://ecommercecontainer@adlsgenecommercepipeline.dfs.core.windows.net/ecommerce/delta/customer_clusters.
Function: Clusters group customers based on TotalSpent and TotalQuantity. Each cluster (0-4) represents a distinct customer segment with similar purchasing behavior, e.g., high spenders, frequent buyers, or low-activity customers. The prediction column assigns each CustomerID to a cluster, reflecting patterns in spending and quantity purchased.

**Next Steps:** To use the Delta folder in Power BI for visualizing results:

Connect to ADLS Gen2: In Power BI, use the Azure Data Lake Storage Gen2 connector. Provide the ADLS URL (e.g., abfss://ecommercecontainer@adlsgenecommercepipeline.dfs.core.windows.net/ecommerce/delta/).
Authenticate: Configure OAuth2 with Azure AD credentials (client ID, secret, tenant ID) or use a service principal.
Access Delta Tables: Navigate to the Delta folder (e.g., customer_clusters). Power BI can read Delta tables directly via the Databricks ODBC/JDBC driver or by querying the Delta files.
Load Data: Select the customer_clusters table to import CustomerID, features, and prediction columns.
Visualize: Create visuals (e.g., scatter plots for TotalSpent vs. TotalQuantity, colored by prediction) to show customer segments.

Results show customer clusters (0-4) based on spending and purchase quantity, enabling analysis of customer behavior patterns.
