def run_analytics():
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, row_number,explode ,udf, regexp_replace, to_timestamp, broadcast, split, trim, lower
    from pyspark.sql.window import Window   
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    # Initialize SparkSession

    spark = SparkSession.builder \
        .appName("analyticSparkJob") \
        .master("local[*]") \
        .getOrCreate()
    
    parquet_path = "file:///opt/airflow/datasets/output"

    dataset = spark.read.parquet(parquet_path)
    dataset.createOrReplaceTempView("final_job_details_view")
    most_in_demand_job_titles = spark.sql("""select job_title, count(*) as job_count
                                         from final_job_details_view
                                         where lower(job_title) like '%data%science%'
                                         group by job_title
                                         order by job_count desc
                                         limit 10
                                
    """)
    print("Most in demand job titles:")
    most_in_demand_job_titles.show()

    top_recruiters = spark.sql("""select company, count(*) as job_count
                              from final_job_details_view
                              where lower(job_title) like '%data%science%'
                                group by company
                                order by job_count desc
                                limit 5
    """)
    print("Top recruiters for data science roles:")
    top_recruiters.show()

    hot_zones = spark.sql("""select job_location, count(*) as job_count
                          from final_job_details_view                           
                            where lower(job_title) like '%data%science%'
                                group by job_location
                                order by job_count desc
                                limit 5                                                 
    """)  
    print("Hot zones for data science roles:")  
    hot_zones.show()

    dataset = dataset.withColumn('skill',explode(split(col('job_skills'),',')))
    dataset = dataset.withColumn('skill',trim(col('skill')))
    dataset = dataset.withColumn('skill',lower(col('skill')))

    senior_skills = dataset.filter(lower(col('job_level')).like('%senior%')).select('skill').distinct()
    junior_skills = dataset.filter(lower(col('job_level')).like('%associate%')).select('skill').distinct()
    
    common_skills = senior_skills.intersect(junior_skills)

    df_common_counts = dataset.join(common_skills, on='skill', how='inner') \
                          .groupBy('skill').count().orderBy(col('count').desc())
    
    df_job_type_skills = dataset.groupBy('job_type','skill').count().orderBy(col('count').desc())
    df_job_type_skills = df_job_type_skills.withColumn('rn',row_number().over(Window.partitionBy('job_type').orderBy(col('count').desc()))).filter(col('rn')==1).drop('rn')
    
    print("Common skills between senior and junior data science roles:")
    df_job_type_skills.show(5)
    
    spark.stop()