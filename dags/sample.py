from airflow.decorators import dag
from airflow.operators.python import PythonOperator
import sys
sys.path.append('/opt/airflow/scripts')
from test_script import hello_airflow
from pyspark.sql import SparkSession
from datetime import datetime

"""@dag
def sample_dag():
    task = PythonOperator(
        task_id='hello_airflow_task',
        python_callable=hello_airflow
    )

sample_dag()"""

def run_pyspark():
    # Initialize SparkSession
    spark = SparkSession.builder \
        .appName("TestSparkJob") \
        .master("local[*]") \
        .getOrCreate()

    # Create a sample DataFrame
    data = [("Alice", 1), ("Bob", 2), ("Cathy", 3)]
    columns = ["name", "value"]
    df = spark.createDataFrame(data, columns)

    # Show the DataFrame
    df.show()

    # Filter and show the DataFrame
    df_filtered = df.filter(df['value'] > 1)
    df_filtered.show()

    # Stop the Spark session
    spark.stop()

# Use the @dag decorator to define the DAG
@dag(
        schedule="0 5 * * *",  # Example: run daily at 5 AM UTC
        start_date=datetime(2025, 9, 1),
        catchup=False,
        tags=["spark"],
    )
def pyspark_dag():

    # Define the task inside the DAG
    task = PythonOperator(
        task_id='pyspark_task',
        python_callable=run_pyspark
    )

# Instantiate the DAG
pyspark_dag()