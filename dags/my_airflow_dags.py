from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from clean_load_data import cleaned_data
from load_data_to_db import load_data_to_postgres
import os, glob, pandas as pd

default_agrs ={
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 4),
}

with DAG('csv_to_postgres_dag', default_args=default_agrs, schedule='@daily', start_date=datetime(2026,2,4), catchup=False) as dag:


    create_schema_task = SQLExecuteQueryOperator(
        task_id='create_schema_task',
        conn_id="postgres_db",
        sql="""CREATE SCHEMA IF NOT EXISTS analytics;""",
    )

    create_customer_task = SQLExecuteQueryOperator(
        task_id='create_customer_task',
        conn_id="postgres_db",
        sql="""
        CREATE TABLE IF NOT EXISTS analytics.dim_customer(
            customer_id SERIAL PRIMARY KEY,
            customer_name VARCHAR(255) NOT NULL,
            state VARCHAR(255) NOT NULL
        );""",
    )

    create_product_task = SQLExecuteQueryOperator(
        task_id='create_product_task',
        conn_id="postgres_db",
        sql="""
        CREATE TABLE IF NOT EXISTS analytics.dim_product(
            product_id SERIAL PRIMARY KEY,
            product VARCHAR(255) NOT NULL
        );""",
    )

    create_time_task = SQLExecuteQueryOperator(
        task_id='create_time_task',
        conn_id="postgres_db",
        sql="""
        CREATE TABLE IF NOT EXISTS analytics.dim_time(
            sale_id SERIAL PRIMARY KEY,
            sale_date DATE NOT NULL,
            sale_month INT NOT NULL,
            sale_year INT NOT NULL
        );""",
    )

    create_fact_table_task = SQLExecuteQueryOperator(
        task_id='create_fact_table_task',
        conn_id="postgres_db",
        sql="""CREATE TABLE IF NOT EXISTS analytics.fact_sales(
            order_id SERIAL PRIMARY KEY,
            product_id INT NOT NULL,
            customer_id INT NOT NULL,
            sale_id INT NOT NULL,
            units_sold INT NOT NULL,
            sales_channel VARCHAR(255) NOT NULL,
            unit_price DOUBLE PRECISION NOT NULL,
            total_sale DOUBLE PRECISION NOT NULL,
            FOREIGN KEY (product_id) REFERENCES analytics.dim_product(product_id),
            FOREIGN KEY (customer_id) REFERENCES analytics.dim_customer(customer_id),
            FOREIGN KEY (sale_id) REFERENCES analytics.dim_time(sale_id)
        );""",
    )

    clean_load_data_task = PythonOperator(
        task_id='clean_load_data_task',
        python_callable=cleaned_data,
        op_kwargs={
            'input_path': '/home/gdata/airflow/data/nigeria_messy_sales_dataset.csv',
            'output_path': '/home/gdata/airflow/data/cleaned_nigeria_sales_dataset.csv'
        }
    )

    load_to_postgres_task = PythonOperator(
        task_id='load_to_postgres_task',
        python_callable=load_data_to_postgres
    )

    create_schema_task >> [create_customer_task, create_product_task, create_time_task] >> create_fact_table_task >>clean_load_data_task >> load_to_postgres_task



#     dag_id='my_first_airflow_dag',
#     start_date=datetime(2025, 8, 1),
#     schedule='@daily', 
#     catchup=False,
# ) as dag:

#     start_task = BashOperator(
#         task_id='start_task',
#         bash_command='echo "Starting the workflow!"',
#     )

#     welcome_task = BashOperator(
#         task_id='welcome_task',
#         bash_command='echo "Welcome, $(whoami)! This is your first Airflow DAG."',
#     )

#     end_task = BashOperator(
#         task_id='end_task',
#         bash_command='echo "Workflow completed!"',
#     )

#     # Define task dependencies
#     start_task >> welcome_task >> end_task