def spark_generate_dummy_csvs():
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType, StructField, StringType
    from pyspark.sql.functions import col, udf
    from pyspark.sql import functions as F
    import os

    # Initialize SparkSession
    spark = SparkSession.builder \
        .appName("DummyFilesSparkJob") \
        .master("local[*]") \
        .getOrCreate()
    
    source_dir = "/opt/airflow/datasets"
    target_dir = "/opt/airflow/datasets/dummy_datasets"

    if not os.path.exists(target_dir):
        os.makedirs(target_dir)

    for filename in os.listdir(source_dir):
        if filename.endswith(".csv"):
            source_path = os.path.join(source_dir, filename)
            target_path = os.path.join(target_dir, f"dummy_{filename}")

            # Read the CSV file
            df = spark.read.option("header", "true").csv(source_path)
            df.printSchema()

            # Create empty DataFrame with same schema
            empty_df = spark.createDataFrame([], df.schema)

            # Write empty DataFrame with header
            empty_df.write.option("header", "true").mode("overwrite").csv(target_path)

            print(f"Dummy CSV written to: {target_path}")

    # Stop the Spark session
    spark.stop()
    
