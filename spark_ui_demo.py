#!/usr/bin/env python3
"""
Spark UI Demonstration Script
============================

This script demonstrates the Spark Web UI capabilities by running
various operations that will be visible in the Spark monitoring interface.

The Spark UI provides:
- Job execution monitoring
- Stage and task details
- SQL query visualization
- Storage information
- Environment configuration
- DAG (Directed Acyclic Graph) visualization

Author: PySpark Workshop
Date: 2024
"""

import time
import webbrowser
from pathlib import Path

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg, max, min, desc
from pyspark.sql.types import DoubleType

# Local utils
from utils import Utils


def create_spark_session_with_ui():
    """
    Create Spark session with UI explicitly enabled and configured
    
    Returns:
        SparkSession: Configured Spark session with UI enabled
    """
    print("🚀 Creating Spark Session with UI enabled...")
    
    spark = SparkSession.builder \
        .appName("NYC-Taxi-Analysis-with-UI") \
        .config("spark.ui.enabled", "true") \
        .config("spark.ui.port", "4040") \
        .config("spark.ui.reverseProxy", "false") \
        .config("spark.ui.showConsoleProgress", "true") \
        .config("spark.sql.repl.eagerEval.enabled", "true") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.eventLog.enabled", "false") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .config("spark.python.worker.reuse", "false") \
        .master("local[2]") \
        .getOrCreate()
    
    # Get the Spark UI URL
    ui_url = f"http://localhost:{spark.sparkContext.uiWebUrl.split(':')[-1]}" if spark.sparkContext.uiWebUrl else "http://localhost:4040"
    
    print(f"✅ Spark Session created successfully!")
    print(f"📊 Spark Version: {spark.version}")
    print(f"🌐 Spark UI available at: {ui_url}")
    print(f"📱 Application ID: {spark.sparkContext.applicationId}")
    
    return spark, ui_url


def demonstrate_spark_jobs(spark, df):
    """
    Run various Spark operations that will be visible in the UI
    
    Args:
        spark: SparkSession
        df: Input DataFrame
    """
    print("\n🔧 Running operations visible in Spark UI...")
    
    # Job 1: Basic counting and caching
    print("\n📊 Job 1: Data Counting and Caching")
    df.cache()  # This will show up in Storage tab
    total_records = df.count()
    print(f"Total records: {total_records:,}")
    time.sleep(2)  # Give time to observe in UI
    
    # Job 2: Complex aggregations
    print("\n📈 Job 2: Revenue Analysis by Vendor")
    revenue_by_vendor = df.groupBy("VendorID") \
        .agg(
            count("*").alias("trip_count"),
            sum("total_amount").alias("total_revenue"),
            avg("total_amount").alias("avg_revenue"),
            max("total_amount").alias("max_revenue"),
            min("total_amount").alias("min_revenue")
        ) \
        .orderBy(desc("total_revenue"))
    
    revenue_results = revenue_by_vendor.collect()
    print("Revenue analysis completed - check UI for job details!")
    time.sleep(2)
    
    # Job 3: Filtering and transformations
    print("\n🚖 Job 3: High-Value Trips Analysis")
    high_value_trips = df.filter(col("total_amount") > 50) \
        .withColumn("tip_percentage", (col("tip_amount") / col("total_amount") * 100)) \
        .select("VendorID", "trip_distance", "total_amount", "tip_amount", "tip_percentage") \
        .orderBy(desc("total_amount"))
    
    high_value_count = high_value_trips.count()
    print(f"High-value trips (>$50): {high_value_count:,}")
    time.sleep(2)
    
    # Job 4: SQL operations (will show in SQL tab)
    print("\n🔍 Job 4: SQL Analysis")
    df.createOrReplaceTempView("taxi_trips")
    
    sql_results = spark.sql("""
        SELECT 
            VendorID,
            COUNT(*) as trip_count,
            AVG(trip_distance) as avg_distance,
            AVG(total_amount) as avg_fare,
            SUM(total_amount) as total_revenue
        FROM taxi_trips 
        WHERE total_amount > 0 AND trip_distance > 0
        GROUP BY VendorID
        ORDER BY total_revenue DESC
    """)
    
    sql_data = sql_results.collect()
    print("SQL analysis completed - check SQL tab in UI!")
    time.sleep(2)
    
    # Job 5: Join operations (creates interesting DAG)
    print("\n🔗 Job 5: Self-Join for Trip Comparison")
    # Create a sample for joining to avoid performance issues
    sample_df = df.sample(0.01, seed=42)  # 1% sample
    
    trip_comparison = sample_df.alias("t1") \
        .join(
            sample_df.alias("t2"),
            (col("t1.PULocationID") == col("t2.DOLocationID")) & 
            (col("t1.VendorID") == col("t2.VendorID")) &
            (col("t1.tpep_pickup_datetime") != col("t2.tpep_pickup_datetime"))
        ) \
        .select(
            col("t1.VendorID"),
            col("t1.PULocationID").alias("location"),
            col("t1.total_amount").alias("pickup_fare"),
            col("t2.total_amount").alias("dropoff_fare")
        )
    
    join_count = trip_comparison.count()
    print(f"Trip comparison pairs found: {join_count:,}")
    time.sleep(2)
    
    print("\n✅ All demonstration jobs completed!")
    print("🎯 Check the Spark UI to see:")
    print("   • Jobs tab: All executed jobs and their stages")
    print("   • Stages tab: Detailed stage information and DAGs") 
    print("   • Storage tab: Cached DataFrames")
    print("   • SQL tab: SQL query plans and execution")
    print("   • Environment tab: Spark configuration")


def open_spark_ui(ui_url):
    """
    Attempt to open Spark UI in the default web browser
    
    Args:
        ui_url: URL of the Spark UI
    """
    print(f"\n🌐 Attempting to open Spark UI at {ui_url}")
    try:
        webbrowser.open(ui_url)
        print("✅ Spark UI opened in your default browser!")
    except Exception as e:
        print(f"⚠️ Could not auto-open browser: {e}")
        print(f"💡 Manually open: {ui_url}")


def create_spark_logs_directory():
    """Create directory for Spark event logs"""
    logs_dir = Path("spark-logs")
    logs_dir.mkdir(exist_ok=True)
    print(f"📁 Created logs directory: {logs_dir.absolute()}")


def print_ui_guide():
    """Print a guide to using the Spark UI"""
    print("\n📚 Spark UI Navigation Guide")
    print("=" * 40)
    print("🏠 **Jobs Tab**: Shows all Spark jobs with status, duration, and stages")
    print("   - Click on job descriptions to see detailed stage information")
    print("   - Shows succeeded/failed/running jobs")
    print()
    print("📊 **Stages Tab**: Detailed view of job stages")
    print("   - DAG visualization showing task dependencies")
    print("   - Task metrics, shuffle read/write, and execution time")
    print("   - Click on stage descriptions for task-level details")
    print()
    print("💾 **Storage Tab**: Information about cached/persisted RDDs and DataFrames")
    print("   - Memory usage, disk usage, and partition information")
    print("   - Shows which data is cached in memory vs spilled to disk")
    print()
    print("🔍 **SQL Tab**: SQL query execution plans and metrics")
    print("   - Physical and logical plans")
    print("   - Query execution DAG")
    print("   - Execution time and row count statistics")
    print()
    print("⚙️ **Environment Tab**: Spark configuration and system properties")
    print("   - All Spark configuration settings")
    print("   - System properties and classpath information")
    print()
    print("🌊 **Streaming Tab**: Real-time streaming statistics (if using Spark Streaming)")
    print()
    print("💡 **Tips for Using the UI:**")
    print("   - Keep the UI open while running Spark jobs")
    print("   - Use it to identify performance bottlenecks")
    print("   - Monitor memory usage and garbage collection")
    print("   - Analyze SQL query performance")
    print("   - Debug failed jobs and stages")


def main():
    """
    Main function demonstrating Spark UI capabilities
    """
    print("🌐 Spark UI Demonstration")
    print("=" * 30)
    
    spark = None
    try:
        # Setup
        create_spark_logs_directory()
        spark, ui_url = create_spark_session_with_ui()
        
        # Print UI guide
        print_ui_guide()
        
        # Open UI in browser
        open_spark_ui(ui_url)
        
        # Load data
        data_file = "data/yellow_tripdata_2024-01_snappy.parquet"
        if not Path(data_file).exists():
            print(f"❌ Data file not found: {data_file}")
            print("💡 Make sure the data file is in the correct location")
            return
        
        print(f"\n📂 Loading data from: {data_file}")
        df = spark.read.parquet(data_file)
        
        # Run demonstration jobs
        demonstrate_spark_jobs(spark, df)
        
        # Keep the application running so user can explore the UI
        print(f"\n🔄 Keeping Spark application running for UI exploration...")
        print(f"🌐 Spark UI: {ui_url}")
        print("⏰ Press Ctrl+C to stop the application and close the UI")
        
        try:
            while True:
                time.sleep(10)
                print(".", end="", flush=True)
        except KeyboardInterrupt:
            print("\n🛑 Stopping application...")
    
    except FileNotFoundError as e:
        print(f"❌ File not found: {e}")
        print("💡 Make sure the data file exists in the data/ directory")
    
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        if spark:
            spark.stop()
            print("🔄 Spark session stopped - UI is now closed")


if __name__ == "__main__":
    main()
