## **Ecommerce MLOps End-End ETL Data Pipeling Using Kaggle Data, Airflow, Docker, Azure ADLS Gen 2 Storage, Databricks with PySpark and PySpark ML (KMeans, VectorAssembler)**
%3CmxGraphModel%3E%3Croot%3E%3CmxCell%20id%3D%220%22%2F%3E%3CmxCell%20id%3D%221%22%20parent%3D%220%22%2F%3E%3CmxCell%20id%3D%222%22%20value%3D%22%26lt%3Bfont%20style%3D%26quot%3Bfont-size%3A%2014px%3B%26quot%3B%26gt%3BGenerate%20Dimensions%20DAG%20Task%26lt%3B%2Ffont%26gt%3B%22%20style%3D%22text%3BstrokeColor%3Dnone%3BfillColor%3Dnone%3Bhtml%3D1%3BfontSize%3D24%3BfontStyle%3D1%3BverticalAlign%3Dmiddle%3Balign%3Dcenter%3B%22%20vertex%3D%221%22%20parent%3D%221%22%3E%3CmxGeometry%20x%3D%22581%22%20y%3D%22114%22%20width%3D%22100%22%20height%3D%2240%22%20as%3D%22geometry%22%2F%3E%3C%2FmxCell%3E%3C%2Froot%3E%3C%2FmxGraphModel%3E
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
