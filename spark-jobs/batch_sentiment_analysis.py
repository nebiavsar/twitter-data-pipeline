#!/usr/bin/env python3
"""
Spark Batch Job for Twitter Sentiment Analysis
Reads from tweets_raw_csv Hive table and writes to batch_airline_sentiment
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, when, round as spark_round
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

def create_spark_session():
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName("TwitterBatchAnalysis") \
        .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
        .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
        .config("spark.sql.catalogImplementation", "hive") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .config("spark.sql.avro.compression.codec", "snappy") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .enableHiveSupport() \
        .getOrCreate()

def process_sentiment_analysis(spark):
    """Process sentiment analysis for airlines"""
    print("=" * 80)
    print("Starting Batch Sentiment Analysis")
    print("=" * 80)
    
    # Define explicit schema for CSV to prevent column misalignment
    schema = StructType([
        StructField("tweet_id", StringType(), True),
        StructField("airline_sentiment", StringType(), True),
        StructField("airline_sentiment_confidence", DoubleType(), True),
        StructField("negativereason", StringType(), True),
        StructField("negativereason_confidence", DoubleType(), True),
        StructField("airline", StringType(), True),
        StructField("airline_sentiment_gold", StringType(), True),
        StructField("name", StringType(), True),
        StructField("negativereason_gold", StringType(), True),
        StructField("retweet_count", IntegerType(), True),
        StructField("text", StringType(), True),
        StructField("tweet_coord", StringType(), True),
        StructField("tweet_created", StringType(), True),
        StructField("tweet_location", StringType(), True),
        StructField("user_timezone", StringType(), True)
    ])
    
    # Valid airline names
    valid_airlines = ["Virgin America", "United", "Southwest", "Delta", 
                      "US Airways", "American"]
    
    # Read directly from HDFS CSV with explicit schema
    print("\n[1/4] Reading data from HDFS...")
    df = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv("hdfs://namenode:9000/project/raw/Tweets.csv")
    
    # Filter only valid airlines
    df = df.filter(col("airline").isin(valid_airlines))
    
    total_records = df.count()
    print(f"✓ Loaded {total_records} records from valid airlines")
    
    # Show sample data
    print("\n[2/4] Sample data:")
    df.select("airline", "airline_sentiment", "retweet_count").show(10, truncate=False)
    
    # Perform aggregation
    print("\n[3/4] Performing sentiment aggregation by airline...")
    sentiment_df = df.groupBy("airline").agg(
        count("*").alias("total_tweets"),
        spark_sum(when(col("airline_sentiment") == "positive", 1).otherwise(0)).alias("positive_count"),
        spark_sum(when(col("airline_sentiment") == "negative", 1).otherwise(0)).alias("negative_count"),
        spark_sum(when(col("airline_sentiment") == "neutral", 1).otherwise(0)).alias("neutral_count")
    )
    
    # Calculate negative ratio
    result_df = sentiment_df.withColumn(
        "negative_ratio",
        spark_round(col("negative_count") / col("total_tweets"), 4)
    ).orderBy(col("negative_ratio").desc())
    
    print("✓ Aggregation completed")
    print("\n[4/4] Results:")
    result_df.show(20, truncate=False)
    
    # Write to HDFS as Parquet
    print(f"\nWriting results to HDFS (Parquet format)...")
    result_df.write \
        .mode("overwrite") \
        .format("parquet") \
        .save("hdfs://namenode:9000/project/batch_results_parquet/")
    
    print("✓ Results saved successfully to HDFS!")
    
    # Verify written data
    print("\nVerifying saved data:")
    verification_df = spark.read.parquet("hdfs://namenode:9000/project/batch_results_parquet/")
    verification_df.show(20, truncate=False)
    
    return result_df

def main():
    """Main execution function"""
    spark = None
    try:
        # Create Spark session
        spark = create_spark_session()
        spark.sparkContext.setLogLevel("WARN")
        
        print(f"✓ Spark Session created: {spark.version}")
        print(f"✓ Connected to Hive Metastore")
        
        # Process data
        result_df = process_sentiment_analysis(spark)
        
        print("\n" + "=" * 80)
        print("Batch Processing Completed Successfully!")
        print("=" * 80)
        
    except Exception as e:
        print(f"\n✗ Error occurred: {str(e)}")
        import traceback
        traceback.print_exc()
        raise
    finally:
        if spark:
            spark.stop()
            print("✓ Spark session stopped")

if __name__ == "__main__":
    main()
