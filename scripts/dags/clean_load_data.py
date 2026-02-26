from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, lower
import re

def cleaned_data(input_path: str, output_path: str) -> None:
    """
    Reads raw data from the specified input path, performs cleaning operations,
    and writes the cleaned data to the specified output path.

    Args:
        input_path (str): The path to the raw input data.
        output_path (str): The path where the cleaned data will be saved.
    """
    # Initialize Spark session
    spark = SparkSession.builder.appName("CleanLoadData").getOrCreate()

    # Read raw data
    raw_df: DataFrame = spark.read.csv(input_path, header=True, inferSchema=True)

    #normalize column names
    normalized_columns = [
        re.sub(r'\W+', '_', col.strip().lower())
        for col in raw_df.columns
    ]

    raw_df = raw_df.toDF(*normalized_columns)

    # Perform cleaning operations
    cleaned_df: DataFrame = (
        raw_df
        .withColumn("units_sold", col("units_sold").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .withColumn("total_sale", col("total_sale").cast("double"))
        .withColumn("customer_name", trim(col("customer_name")))
        .withColumn("state", lower(col("state")))
        .withColumn("product", lower(col("product")))
        .withColumn("sales_channel", lower(col("sales_channel")))
        .dropna(subset=["sales_channel"])
        .dropna(subset=["customer_name", "order_id"])
        .dropna(subset=["units_sold", "unit_price", "total_sale"], how="all")
        .fillna(0, subset=["units_sold", "unit_price", "total_sale"])
        
    )

    # Write cleaned data to output path
    cleaned_df.write.csv(output_path, header=True, mode='overwrite')

    # Stop Spark session
    spark.stop()

    return output_path

    