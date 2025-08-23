import os
import logging
import pandas as pd
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

def generate_dimension_csvs():
    """
    Reads cleaned CSV, generates dimension and fact tables,
    and writes them as Parquet files to ADLS Gen2.
    """
    # ADLS configuration
    ADLS_ACCOUNT_NAME = os.environ["AZURE_STORAGE_ACCOUNT_NAME"]
    CONTAINER = "ecommercecontainer"
    BASE_PATH = "ecommerce/outputs/"

    # Azure AD authentication
    credential = ClientSecretCredential(
        tenant_id=os.environ["AZURE_TENANT_ID"],
        client_id=os.environ["AZURE_CLIENT_ID"],
        client_secret=os.environ["AZURE_CLIENT_SECRET"]
    )
    service_client = DataLakeServiceClient(
        account_url=f"https://{ADLS_ACCOUNT_NAME}.dfs.core.windows.net",
        credential=credential
    )

    # Ensure container exists
    try:
        service_client.create_file_system(CONTAINER)
        logging.info(f"Created container {CONTAINER}")
    except Exception:
        logging.info(f"Container {CONTAINER} already exists")

    filesystem_client = service_client.get_file_system_client(CONTAINER)

    # Create folders if not exist
    for folder in BASE_PATH.strip("/").split("/"):
        folder_client = filesystem_client.get_directory_client(folder)
        try:
            folder_client.create_directory()
        except Exception:
            pass  # directory exists

    # Input cleaned data
    input_path = "/opt/airflow/data/cleaned/cleaned_data.csv"
    logging.info(f"Reading cleaned data from {input_path}")
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"{input_path} does not exist")
    df = pd.read_csv(input_path)
    df['InvoiceDate'] = pd.to_datetime(df['InvoiceDate'])

    # Dimension tables
    dim_customer = df[['CustomerID', 'Country']].drop_duplicates()
    dim_product = df[['StockCode', 'Description']].drop_duplicates()
    dim_date = df[['InvoiceDate']].drop_duplicates().copy()
    dim_date['date_id'] = range(1, len(dim_date) + 1)
    dim_date['year'] = dim_date['InvoiceDate'].dt.year
    dim_date['month'] = dim_date['InvoiceDate'].dt.month
    dim_date['day'] = dim_date['InvoiceDate'].dt.day
    dim_date['weekday'] = dim_date['InvoiceDate'].dt.day_name()
    dim_date['quarter'] = dim_date['InvoiceDate'].dt.quarter

    # Fact table
    date_lookup = dict(zip(dim_date['InvoiceDate'], dim_date['date_id']))
    fact_sales = df[['InvoiceNo', 'StockCode', 'CustomerID', 'Quantity', 'UnitPrice']].copy()
    fact_sales['date_id'] = df['InvoiceDate'].map(date_lookup)

    def upload_parquet(df_table, filename):
    # Force timestamps to microseconds so Spark can read them
        parquet_bytes = df_table.to_parquet(
            index=False,
            engine="pyarrow",
            coerce_timestamps="us",   # <-- force microseconds
            allow_truncated_timestamps=True
        )
        file_client = filesystem_client.get_file_client(f"{BASE_PATH}{filename}")
        file_client.upload_data(parquet_bytes, overwrite=True)
        logging.info(f"Written {filename} to ADLS")


    upload_parquet(dim_customer, "customers.parquet")
    upload_parquet(dim_product, "products.parquet")
    upload_parquet(dim_date, "dates.parquet")
    upload_parquet(fact_sales, "sales.parquet")

    logging.info("Successfully generated dimension and fact tables to ADLS")
