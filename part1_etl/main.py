import os
import sys
import time

# Must be set before Spark starts
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin" + os.pathsep + os.environ["PATH"]

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_date,col,count,avg,when,round as spark_round


def create_spark_session():
    print("Initialising Spark with the Delta JAR (new version)")
    builder = (
        SparkSession.builder
        .appName("NYC Taxi Mini Project - Part 1 ETL")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
    )
    # Adds the Delta JAR that matches the installed delta-spark and pyspark
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def extract_data(spark, path):
    print("===== Extraction has started =====")
    print(f"Loading raw data from: {path}")
    df = spark.read.parquet(path)
    print(f"Extracted {df.count():,} raw records.")
    return df

def validate_data(df):
    """Print and return the number of nulls in each column."""
    print("===== VALIDATING DATA =====")
    null_counts = df.select(
        [count(when(col(c).isNull(), 1)).alias(c) for c in df.columns]
    ).first().asDict()

    for name, nulls in null_counts.items():
        print(f"  {name}: {nulls:,} nulls")
    return null_counts


def clean_data(df):
    print("===== CLEANING DATA =====")
    cleaned_df = df.filter("""
        fare_amount > 0
        AND trip_distance > 0
        AND total_amount > 0
        AND passenger_count > 0
        AND tpep_pickup_datetime >= '2024-01-01'
        AND tpep_pickup_datetime < '2024-02-01'
    """)
    print(f"Cleaned rows: {cleaned_df.count():,}")
    return cleaned_df

def transform_data(df):
    transformed_df = df.withColumn("pickup_date", to_date("tpep_pickup_datetime"))
    print("Added column: pickup_date")
    print(f"Transformation complete. Clean records: {transformed_df.count():,}")
    
    return transformed_df

def load_data(df,path):
    print(f"Loading data into partitioned Delta format at: {path}")
    df.coalesce(1).write.format("delta") \
        .mode("overwrite") \
            .partitionBy("pickup_date") \
                .save(path)
    print(f"Saved Delta table to: {path}")            
    print("ETL Job Finished Successfully!")            
    



if __name__ == "__main__":
    script_dir = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.normpath(os.path.join(script_dir, "..", "data"))

    RAW_INPUT = os.path.join(data_dir, "yellow_tripdata_2024-01.parquet")
    CLEANED_OUTPUT = os.path.join(data_dir, "cleaned_taxi_data")

    if not os.path.exists(RAW_INPUT):
        sys.exit(f"File cannot be found: {RAW_INPUT}")

    start = time.time()
    spark = create_spark_session()

    try:
        raw_df = extract_data(spark, RAW_INPUT)
        print(f"Finished in {time.time() - start:.1f} seconds")
        
        validate_df = validate_data(raw_df)
        
        cleaned_data = clean_data(raw_df)
        validate_df = validate_data(cleaned_data)
        transformed_data = transform_data(cleaned_data)
        
        load_df = load_data(transformed_data, CLEANED_OUTPUT)
        
        print(f" Total ETL Execution Time: {time.time() - start:.2f} seconds")  
        
        
        

    except Exception as e:
        print(f"Critical Pipeline Failure: {e}")
        raise

    finally:
        spark.stop()

