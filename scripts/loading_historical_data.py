def load_hist_data():
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, row_number, udf, regexp_replace, to_timestamp, broadcast
    from pyspark.sql.window import Window   
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    # Initialize SparkSession

    spark = SparkSession.builder \
        .appName("HistoricalSparkJob") \
        .master("local[*]") \
        .getOrCreate()

    # Load historical data from CSV
    job_skills_schema = StructType([
        StructField("job_link",StringType(),False),
        StructField("job_skills",StringType(),True)
        ])
    # Show the data (for demonstration purposes)
    job_skills = spark.read.format('csv').option('header',True).schema(job_skills_schema).option('mode','DROPMALFORMED').load("file:///opt/airflow/datasets/job_skills.csv")
    job_skills = job_skills.na.drop(subset=["job_link"])
    print(job_skills.count())

    def normalize_skills(skills_str):
        if not skills_str:
            return ""
        skills = [skill.strip().lower() for skill in skills_str.split(",")]
        seen = set()
        unique_skills = []
        for skill in skills:
            if skill not in seen:
                seen.add(skill)
                unique_skills.append(skill)
        return ",".join(unique_skills)

    normalize_skills_udf = udf(normalize_skills, StringType())
    normalized_job_skills = job_skills.withColumn('job_skills',normalize_skills_udf(col("job_skills")))

    print(normalized_job_skills.count())

    job_summary = spark.read.format('csv').option('inferSchema', True).option('header',True) \
    .option('multiline',True).option('quote','"').option('escape','"') \
    .load("file:///opt/airflow/datasets/job_summary.csv")
    
    job_summary = job_summary.na.drop(subset=["job_link"])
    print(job_summary.count())
    
    job_postings_schema = StructType([
            StructField('job_link',StringType(),False),
            StructField("last_processed_time",StringType(),True),
            StructField("last_status",StringType(),True),
            StructField("got_summary",StringType(),True),
            StructField("got_ner",StringType(),True),
            StructField("is_being_worked",StringType(),True),
            StructField("job_title",StringType(),True),
            StructField("company",StringType(),True),
            StructField("job_location",StringType(),True),
            StructField("first_seen",StringType(),True),
            StructField("search_city",StringType(),True),
            StructField("search_country",StringType(),True),
            StructField("search_position",StringType(),True),
            StructField("job_level",StringType(),True),
            StructField("job_type",StringType(),True)
        ])
    
    job_postings = spark.read.format('csv').option('header',True).schema(job_postings_schema) \
        .option('multiline',True).option('quote','"').option('escape','"') \
        .option('mode','DROPMALFORMED').load("file:///opt/airflow/datasets/job_postings.csv")
    job_postings = job_postings.na.drop(subset=["job_link"])

    job_postings = job_postings.withColumn('last_processed_time',regexp_replace("last_processed_time",r"\+00$","")) \
                           .withColumn('last_processed_time',to_timestamp("last_processed_time","yyyy-MM-dd HH:mm:ss.SSSSSS"))
    job_postings.printSchema()

    window = Window.partitionBy("job_link").orderBy(col("last_processed_time").desc())
    job_postings_cleaned = job_postings.withColumn('rn',row_number().over(window)).filter(col("rn")==1).drop("rn")
    print(job_postings.count())

    combined_df = job_postings_cleaned.join(broadcast(normalized_job_skills),on="job_link",how="inner") \
                                  .join(job_summary, on = 'job_link',how="left")
    
    parquet_path = "file:///opt/airflow/datasets/output"
    
    combined_df.write.mode("overwrite").parquet(parquet_path)
    
    # Stop the Spark session
    spark.stop()