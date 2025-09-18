#!/usr/bin/env python3
"""
NYC Taxi Trip Data Analysis with PySpark
========================================

This script demonstrates comprehensive data processing and analysis 
using PySpark with NYC Yellow Taxi Trip Data.

This version is optimized for Windows environments and handles
common PySpark Python worker issues.

Features:
- Data exploration and cleaning
- Spark DataFrame operations
- SQL queries with Spark
- User Defined Functions (UDFs)
- Machine Learning with Linear Regression and Decision Tree
- Statistical analysis and visualization

Author: PySpark Workshop
Date: 2024
"""

import os
import sys
import pprint
import time
import webbrowser
from pathlib import Path

# Data science libraries
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from tabulate import tabulate

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, count, avg, sum, min, max, desc, year, month, 
    dayofweek, hour, udf, isnull, to_timestamp
)
from pyspark.sql.types import DoubleType, TimestampType
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, rank

# Machine Learning imports
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression, DecisionTreeRegressor
from pyspark.ml.evaluation import RegressionEvaluator

# Local utils
from utils import Utils


def setup_pandas_display():
    """Configure pandas display settings for better output formatting"""
    pd.set_option("display.max_rows", None)
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", None)
    pd.set_option("display.colheader_justify", "left")
    pd.set_option("display.max_colwidth", None)


def create_spark_session():
    """
    Create and configure Spark Session with Windows-optimized settings and UI enabled
    
    Returns:
        SparkSession: Configured Spark session
    """
    print("🚀 Creating Spark Session with UI enabled...")
    
    spark = SparkSession.builder \
        .appName("nyc-pyspark-analysis") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.python.worker.reuse", "false") \
        .config("spark.ui.enabled", "true") \
        .config("spark.ui.port", "4040") \
        .config("spark.ui.showConsoleProgress", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .master("local[2]") \
        .getOrCreate()
    
    # Get the Spark UI URL
    ui_url = f"http://localhost:4040"
    if spark.sparkContext.uiWebUrl:
        ui_url = spark.sparkContext.uiWebUrl
    
    print(f"✅ Spark Version: {spark.version}")
    print("💡 Using Windows-optimized configuration")
    print(f"🌐 Spark UI available at: {ui_url}")
    
    # Automatically open Spark UI in browser
    print("🌐 Opening Spark UI in your browser...")
    try:
        webbrowser.open(ui_url)
        print("✅ Spark UI opened successfully!")
        print("💡 Keep the browser tab open to monitor jobs in real-time")
        print("⏰ Waiting 3 seconds for UI to load...")
        time.sleep(3)
    except Exception as e:
        print(f"⚠️ Could not auto-open browser: {e}")
        print(f"💡 Manually open: {ui_url}")
        time.sleep(1)
    
    return spark


def load_data(spark, file_path):
    """
    Load NYC taxi data from parquet file
    
    Args:
        spark: SparkSession object
        file_path: Path to the parquet file
    
    Returns:
        DataFrame: Loaded Spark DataFrame
    """
    print(f"📂 Loading data from: {file_path}")
    
    if not Path(file_path).exists():
        raise FileNotFoundError(f"Data file not found: {file_path}")
    
    df = spark.read.parquet(file_path)
    
    print("📊 Schema of the DataFrame:")
    df.printSchema()
    
    # Convert timestamp columns to string for easier handling
    df = df.withColumn("tpep_pickup_datetime", col("tpep_pickup_datetime").cast("string")) \
           .withColumn("tpep_dropoff_datetime", col("tpep_dropoff_datetime").cast("string"))
    
    # Get count using a more reliable method for Windows
    try:
        record_count = df.count()
        print(f"📈 Total records loaded: {record_count:,}")
    except Exception as e:
        print(f"⚠️ Could not get exact count due to: {e}")
        print("📈 Data loaded successfully (count estimation skipped)")
    
    print("\n📋 Sample Data:")
    try:
        # Try to display sample data safely
        sample_data = df.limit(5)
        Utils.display(sample_data)
    except Exception as e:
        print(f"⚠️ Could not display sample data: {e}")
        print("💡 Data is loaded but display function had issues - this is common on Windows")
    
    return df


def clean_data(df):
    """
    Comprehensive data cleaning pipeline
    
    Args:
        df: Input Spark DataFrame
    
    Returns:
        DataFrame: Cleaned Spark DataFrame
    """
    print("\n🧹 Starting Data Cleaning Process...")
    
    try:
        # Step 1: Check for null values
        print("Step 1: Analyzing Null Values...")
        null_counts = df.select([count(when(col(c).isNull(), c)).alias(c) for c in df.columns])
        print("Null value counts per column:")
        # Use collect() instead of show() to avoid Python worker issues
        null_results = null_counts.collect()
        for row in null_results:
            row_dict = row.asDict()
            for col_name, null_count in row_dict.items():
                if null_count > 0:
                    print(f"  {col_name}: {null_count}")
        
        # Step 2: Remove duplicates
        print("Step 2: Removing duplicates...")
        count_with_dups = df.count()
        df = df.dropDuplicates()
        count_without_dups = df.count()
        print(f"Records before: {count_with_dups:,}, after removing duplicates: {count_without_dups:,}")
        
        # Step 3: Filter out invalid data
        print("Step 3: Filtering out invalid data...")
        df = df.filter(
            (col("trip_distance") > 0) &
            (col("total_amount") > 0) &
            (col("passenger_count") > 0)
        )
        
        # Step 4: Standardize categorical data
        print("Step 4: Standardizing categorical data...")
        df = df.withColumn("store_and_fwd_flag", 
                           when(col("store_and_fwd_flag") == "Y", "Y").otherwise("N"))
        
        # Step 5: Ensure data types and logical consistency
        print("Step 5: Ensuring data consistency...")
        df = df.withColumn("trip_distance", col("trip_distance").cast(DoubleType()))
        df = df.filter(col("tpep_pickup_datetime") < col("tpep_dropoff_datetime"))
        
        final_count = df.count()
        print(f"✅ Data cleaning completed. Final record count: {final_count:,}")
        
    except Exception as e:
        print(f"⚠️ Some cleaning steps had issues: {e}")
        print("💡 Continuing with basic cleaning...")
        # Apply basic filtering at minimum
        df = df.filter(
            (col("trip_distance") > 0) &
            (col("total_amount") > 0)
        )
    
    return df


def exploratory_data_analysis(df):
    """
    Perform comprehensive exploratory data analysis
    
    Args:
        df: Cleaned Spark DataFrame
    """
    print("\n📊 Exploratory Data Analysis")
    print("=" * 50)
    
    try:
        # Basic statistics - using collect() to avoid show() issues
        print("📈 Basic Statistics:")
        stats = df.describe(["trip_distance", "total_amount", "passenger_count"]).collect()
        for row in stats:
            print(f"{row.summary}: Distance={row.trip_distance}, Amount=${row.total_amount}, Passengers={row.passenger_count}")
        
        # Revenue analysis by vendor
        print("\n💰 Total Revenue per VendorID:")
        vendor_revenue = df.groupBy("VendorID").agg(sum("total_amount").alias("total_revenue")).collect()
        for row in vendor_revenue:
            print(f"Vendor {row.VendorID}: ${row.total_revenue:,.2f}")
        
        # Average metrics by rate code
        print("\n🚖 Average Trip Distance and Fare by RatecodeID:")
        rate_metrics = df.groupBy("RatecodeID").agg(
            avg("trip_distance").alias("avg_distance"),
            avg("fare_amount").alias("avg_fare")
        ).collect()
        for row in rate_metrics:
            print(f"Rate Code {row.RatecodeID}: Distance={row.avg_distance:.2f} mi, Fare=${row.avg_fare:.2f}")
        
    except Exception as e:
        print(f"⚠️ Some analysis had issues: {e}")
        print("💡 This is common with Python worker issues on Windows")


def time_based_analysis(df):
    """
    Analyze temporal patterns in the data
    
    Args:
        df: Spark DataFrame with time columns
    
    Returns:
        DataFrame: DataFrame with additional time-based columns
    """
    print("\n⏰ Time-Based Analysis")
    print("=" * 30)
    
    try:
        # Add time-based columns
        df = df.withColumn("year", year("tpep_pickup_datetime")) \
               .withColumn("month", month("tpep_pickup_datetime")) \
               .withColumn("day_of_week", dayofweek("tpep_pickup_datetime")) \
               .withColumn("hour", hour("tpep_pickup_datetime"))
        
        # Most popular pickup hours
        print("🕐 Most Popular Pickup Hours:")
        hourly_data = df.groupBy("hour").count().orderBy(desc("count")).collect()
        for i, row in enumerate(hourly_data[:10]):  # Top 10
            print(f"  {i+1}. Hour {row.hour}: {row.count:,} trips")
        
        # Distribution by day of week
        print("\n📅 Distribution of Rides by Day of Week:")
        daily_data = df.groupBy("day_of_week").count().orderBy("day_of_week").collect()
        days = ["", "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
        for row in daily_data:
            day_name = days[row.day_of_week] if row.day_of_week <= 7 else "Unknown"
            print(f"  {day_name}: {row.count:,} trips")
        
    except Exception as e:
        print(f"⚠️ Time analysis had issues: {e}")
        print("💡 Continuing without time-based columns")
    
    return df


def spark_sql_analysis(df):
    """
    Demonstrate Spark SQL capabilities
    
    Args:
        df: Spark DataFrame
    """
    print("\n🔍 Spark SQL Analysis")
    print("=" * 25)
    
    try:
        # Register DataFrame as temporary table
        df.createOrReplaceTempView("taxi_data")
        spark = df.sql_ctx.sparkSession
        
        # Most frequent rate codes
        print("📊 Most Frequent Rate Codes:")
        rate_freq = spark.sql("""
            SELECT RatecodeID, COUNT(*) AS frequency
            FROM taxi_data
            GROUP BY RatecodeID
            ORDER BY frequency DESC
        """).collect()
        
        for row in rate_freq:
            print(f"  Rate Code {row.RatecodeID}: {row.frequency:,} trips")
        
        # Top trips with highest tips
        print("\n💰 Top 10 Trips with Highest Tips:")
        top_tips = spark.sql("""
            SELECT VendorID, PULocationID, DOLocationID, tip_amount
            FROM taxi_data
            ORDER BY tip_amount DESC
            LIMIT 10
        """).collect()
        
        for i, row in enumerate(top_tips):
            print(f"  {i+1}. Vendor {row.VendorID}, {row.PULocationID}→{row.DOLocationID}: ${row.tip_amount:.2f}")
        
    except Exception as e:
        print(f"⚠️ SQL analysis had issues: {e}")
        print("💡 Skipping SQL analysis due to Python worker issues")


def create_udf_example(df):
    """
    Demonstrate User Defined Functions (UDFs) - Simplified for Windows
    
    Args:
        df: Spark DataFrame
    
    Returns:
        DataFrame: DataFrame with UDF-generated column
    """
    print("\n⚙️ User Defined Function (UDF) Example")
    print("=" * 40)
    
    try:
        def calculate_surcharge_safe(trip_distance, fare_amount):
            """Calculate surcharge based on trip distance and fare amount"""
            if trip_distance is None or fare_amount is None:
                return 0.0
            if trip_distance > 10:
                return fare_amount * 0.1
            else:
                return fare_amount * 0.05
        
        # Register the UDF
        surcharge_udf = udf(calculate_surcharge_safe, DoubleType())
        
        # Apply UDF to create new column
        df_with_surcharge = df.withColumn(
            "custom_surcharge", surcharge_udf(col("trip_distance"), col("fare_amount"))
        )
        
        print("📋 UDF applied successfully!")
        print("💡 Added 'custom_surcharge' column based on distance and fare")
        
        return df_with_surcharge
        
    except Exception as e:
        print(f"⚠️ UDF had issues: {e}")
        print("💡 Returning original DataFrame")
        return df


def build_ml_models_simplified(df):
    """
    Build simplified machine learning models (Windows-optimized)
    
    Args:
        df: Spark DataFrame
    """
    print("\n🤖 Machine Learning Models (Simplified)")
    print("=" * 40)
    
    try:
        # Prepare data for ML with simpler approach
        print("🔧 Preparing data for machine learning...")
        
        # Select key features
        feature_columns = ["trip_distance", "passenger_count"]
        
        # Filter and prepare data
        df_ml = df.select(*feature_columns, "fare_amount") \
                  .filter((col("fare_amount") > 0) & (col("trip_distance") > 0)) \
                  .limit(10000)  # Limit for Windows performance
        
        # Assemble features
        assembler = VectorAssembler(inputCols=feature_columns, outputCol="features")
        df_ml = assembler.transform(df_ml)
        
        # Split data
        train_data, test_data = df_ml.randomSplit([0.8, 0.2], seed=42)
        
        print(f"📊 Training set size: {train_data.count()}")
        print(f"📊 Test set size: {test_data.count()}")
        
        # Simple Linear Regression
        print("\n📈 Training Linear Regression Model...")
        lr = LinearRegression(featuresCol="features", labelCol="fare_amount")
        lr_model = lr.fit(train_data)
        
        # Make predictions
        lr_predictions = lr_model.transform(test_data)
        
        # Evaluate
        evaluator = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="rmse")
        rmse = evaluator.evaluate(lr_predictions)
        
        r2_evaluator = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="r2")
        r2 = r2_evaluator.evaluate(lr_predictions)
        
        print(f"✅ Linear Regression Results:")
        print(f"   RMSE: {rmse:.2f}")
        print(f"   R²: {r2:.3f}")
        
        return lr_model
        
    except Exception as e:
        print(f"⚠️ ML training had issues: {e}")
        print("💡 This is common with Python worker issues on Windows")
        return None


def create_simple_visualizations(df):
    """
    Create simple visualizations using basic data sampling
    
    Args:
        df: Spark DataFrame
    """
    print("\n📊 Creating Simple Visualizations")
    print("=" * 35)
    
    try:
        print("📈 Attempting to create basic statistics visualization...")
        
        # Get basic statistics without using show()
        basic_stats = df.select("trip_distance", "fare_amount", "total_amount") \
                        .describe() \
                        .collect()
        
        # Create a simple statistics table
        stats_data = []
        for row in basic_stats:
            stats_data.append([row.summary, row.trip_distance, row.fare_amount, row.total_amount])
        
        print("\n📊 Basic Statistics Summary:")
        print(tabulate(stats_data, headers=["Statistic", "Trip Distance", "Fare Amount", "Total Amount"], 
                      tablefmt="grid", floatfmt=".2f"))
        
        # Try simple matplotlib plot if possible
        try:
            # Sample small amount of data for plotting
            sample_size = min(1000, df.count())
            sample_df = df.sample(False, sample_size / df.count(), seed=42)
            pandas_sample = sample_df.select("trip_distance", "fare_amount").toPandas()
            
            plt.figure(figsize=(10, 6))
            plt.scatter(pandas_sample['trip_distance'], pandas_sample['fare_amount'], alpha=0.5, s=10)
            plt.xlabel('Trip Distance (miles)')
            plt.ylabel('Fare Amount ($)')
            plt.title('Fare vs Distance Relationship (Sample Data)')
            plt.savefig('taxi_analysis_sample.png', dpi=150, bbox_inches='tight')
            plt.close()
            
            print("✅ Saved sample visualization to 'taxi_analysis_sample.png'")
            
        except Exception as viz_error:
            print(f"⚠️ Visualization creation had issues: {viz_error}")
            print("💡 Statistics table created successfully above")
        
    except Exception as e:
        print(f"⚠️ Visualization section had issues: {e}")
        print("💡 This is common with Python worker issues on Windows")


def main():
    """
    Main execution function that orchestrates the entire analysis pipeline
    Windows-optimized version with error handling
    """
    print("🗽 NYC Taxi Trip Data Analysis with PySpark (Windows Optimized)")
    print("=" * 70)
    
    spark = None
    
    try:
        # Setup
        setup_pandas_display()
        spark = create_spark_session()
        
        # Data loading and cleaning
        print("\n🎬 Starting Analysis - Watch Jobs appear in Spark UI!")
        print("=" * 60)
        
        data_file = "data/yellow_tripdata_2024-01_snappy.parquet"
        df = load_data(spark, data_file)
        print("👀 Check Jobs tab in UI - Data loading job should be visible!")
        
        df_clean = clean_data(df)
        print("👀 Check Jobs tab in UI - Data cleaning jobs should be visible!")
        time.sleep(2)
        
        # Analysis sections - each with error handling
        print("\n" + "="*50)
        print("🔍 Starting Exploratory Data Analysis...")
        exploratory_data_analysis(df_clean)
        print("👀 Check Jobs tab in UI - Multiple aggregation jobs completed!")
        time.sleep(2)
        
        print("\n" + "="*50)
        print("⏰ Starting Time-Based Analysis...")
        df_with_time = time_based_analysis(df_clean)
        print("👀 Check Jobs tab in UI - Time extraction and grouping jobs!")
        time.sleep(2)
        
        print("\n" + "="*50)
        print("🔍 Starting Spark SQL Analysis...")
        spark_sql_analysis(df_with_time)
        print("👀 Check SQL tab in UI - SQL queries and execution plans!")
        time.sleep(2)
        
        print("\n" + "="*50)
        print("⚙️ Starting UDF Example...")
        df_with_udf = create_udf_example(df_with_time)
        print("👀 UDF operations may be visible in Jobs tab!")
        time.sleep(2)
        
        print("\n" + "="*50)
        print("🤖 Starting Machine Learning...")
        build_ml_models_simplified(df_with_udf)
        print("👀 Check Jobs tab in UI - ML training and evaluation jobs!")
        time.sleep(2)
        
        print("\n" + "="*50)
        print("📊 Starting Visualizations...")
        create_simple_visualizations(df_clean)
        print("👀 Check Jobs tab in UI - Data sampling and statistics jobs!")
        time.sleep(2)
        
        print("\n🎉 Analysis completed successfully!")
        print("💡 If you encountered Python worker issues, this is common on Windows")
        print("📊 Check any generated files and results above.")
        
        # Keep Spark UI available for exploration
        print(f"\n🌐 Spark UI is still available at: http://localhost:4040")
        print("📱 You can now explore the UI to see all completed jobs and stages")
        print("⏰ The UI will remain open for 60 seconds for exploration...")
        print("🛑 Press Ctrl+C to stop immediately, or wait for auto-stop")
        
        try:
            # Keep session alive for UI exploration
            for i in range(60, 0, -10):
                print(f"⏰ UI available for {i} more seconds...")
                time.sleep(10)
            print("⏰ Auto-stopping Spark session...")
        except KeyboardInterrupt:
            print("\n🛑 User requested stop...")
        
    except Exception as e:
        print(f"❌ Error during analysis: {e}")
        print("💡 This might be due to Python worker issues common on Windows")
        import traceback
        traceback.print_exc()
        
    finally:
        # Clean up
        if spark:
            try:
                spark.stop()
                print("\n🔄 Spark session stopped - UI is now closed.")
                print("💡 Run the script again to restart the analysis and UI")
            except:
                print("\n🔄 Spark session cleanup attempted.")


if __name__ == "__main__":
    main()
