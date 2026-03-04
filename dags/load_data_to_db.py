from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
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
            # Convert sale_date to datetime for consistency
            df['sale_date'] = pd.to_datetime(df['sale_date'])
            
            # Load dimension tables
            # 1. Load dim_customer (unique customers)
            customers = df[['customer_name', 'state']].drop_duplicates()
            customers.to_sql('dim_customer', engine, schema='analytics', if_exists='append', index=False)

            # 2. Load dim_product (unique products)
            products = df[['product']].drop_duplicates(subset=['product'])
            products.to_sql('dim_product', engine, schema='analytics', if_exists='append', index=False)

            # 3. Load dim_time (unique dates)
            times = df[['sale_date']].drop_duplicates().copy()
            times['sale_month'] = times['sale_date'].dt.month
            times['sale_year'] = times['sale_date'].dt.year
            times.to_sql('dim_time', engine, schema='analytics', if_exists='append', index=False)

            # 4. Load fact_sales (with foreign key references)
            # Get the IDs from the dimension tables
            with engine.connect() as conn:
                customers_df = pd.read_sql('SELECT customer_id, customer_name, state FROM analytics.dim_customer', conn)
                products_df = pd.read_sql('SELECT product_id, product FROM analytics.dim_product', conn)
                times_df = pd.read_sql('SELECT sale_id, sale_date FROM analytics.dim_time', conn)

            # Ensure consistent data types before merging
            times_df['sale_date'] = pd.to_datetime(times_df['sale_date'])
            
            # Merge to get IDs
            fact_df = df.merge(customers_df, on=['customer_name', 'state'], how='left')
            fact_df = fact_df.merge(products_df, on=['product'], how='left')
            fact_df = fact_df.merge(times_df, on='sale_date', how='left')

            # Select only the columns needed for fact table (exclude order_id - it's auto-generated as SERIAL)
            fact_sales = fact_df[['product_id', 'customer_id', 'sale_id', 'units_sold', 'sales_channel', 'unit_price', 'total_sale']]

            # drop any rows where the foreign keys weren't resolved
            missing_fks = fact_sales[['product_id', 'customer_id', 'sale_id']].isnull().any(axis=1)
            if missing_fks.any():
                count_missing = missing_fks.sum()
                print(f"⚠️ Dropping {count_missing} rows with unresolved foreign keys")
                fact_sales = fact_sales.loc[~missing_fks]

            # Load fact_sales
            fact_sales.to_sql('fact_sales', engine, schema='analytics', if_exists='append', index=False)
            
            print("✓ Successfully loaded data into star schema!")

    except Exception as e:
        print(f"Error! Pipeline failed: {e}")
        raise e