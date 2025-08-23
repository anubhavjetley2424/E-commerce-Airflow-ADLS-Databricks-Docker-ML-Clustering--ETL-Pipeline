from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from datetime import datetime
import os
import logging

# Import your existing callables
from load_data import download_from_kaggle, clean_data
from generate_dimensions import generate_dimension_csvs

# Azure libs
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient


with DAG(
    dag_id="ecommerce_pipeline_adls_delta",
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["etl", "adls", "delta", "ecommerce"],
) as dag:

    download_task = PythonOperator(
        task_id="download_data",
        python_callable=download_from_kaggle,
    )

    clean_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )

    generate_dim_fact = PythonOperator(
        task_id="generate_dimensions",
        python_callable=generate_dimension_csvs,
    )

    run_notebook = DatabricksSubmitRunOperator(
        task_id="customer_segmentation",
        databricks_conn_id="databricks_default",
        json={
            "existing_cluster_id": "0819-025948-482vm4rc",   # must exist & be running
            "notebook_task": {
                "notebook_path": "/Workspace/Users/anubhav.jetley123@gmail.com/e-commerce-pipeline"
            },
        }
    )       




    # Chain: download → clean → generate → upload → databricks
    download_task >> clean_task >> generate_dim_fact >> run_notebook
