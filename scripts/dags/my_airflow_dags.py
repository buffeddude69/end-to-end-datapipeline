from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from clean_load_data import cleaned_data
import os, glob, pandas as pd


def load_data_to_postgres(**kwargs):
    try:
        # Get the cleaned data path from XCom
        cleaned_path = kwargs['ti'].xcom_pull(task_ids='clean_load_data_task')

        # Read the cleaned data into a DataFrame
        csv_file = glob.glob(os.path.join(cleaned_path, '*.csv'))[0]  # Assuming there's only one CSV file
        df = pd.read_csv(csv_file)

        # Establish connection to PostgreSQL
        postgres_hook = PostgresHook(postgres_conn_id='postgres_db')
        engine = postgres_hook.get_sqlalchemy_engine()

        if df.isnull().sum().sum() > 0:
            raise ValueError("Dataset contains null values")

        else:
            # Load data into PostgreSQL
            df.to_sql('sales_data', engine, if_exists='replace', index=False)

    except Exception as e:
        print(f"Error! Pipeline failed: {e}")
        raise e

default_agrs ={
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 4),
}

with DAG('csv_to_postgres_dag', default_args=default_agrs, schedule='@daily', start_date=datetime(2026,2,4), catchup=False) as dag:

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

    clean_load_data_task >> load_to_postgres_task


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