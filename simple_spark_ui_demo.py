#!/usr/bin/env python3
"""
Simple Spark UI Demonstration Script
====================================

This script provides a basic demonstration of the Spark Web UI 
that works reliably on Windows without complex Python worker operations.

The Spark UI provides real-time monitoring of:
- Jobs and their execution status
- Stages and task details
- Storage information
- SQL queries and their execution plans

Author: PySpark Workshop  
Date: 2024
"""

import time
import webbrowser
from pathlib import Path

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg, desc


def create_simple_spark_session():
    """
    Create a simple Spark session optimized for Windows with UI enabled
    
    Returns:
        tuple: (SparkSession, UI URL)
    """
    print("🚀 Creating Simple Spark Session with UI...")
    
    spark = SparkSession.builder \
        .appName("Simple-Spark-UI-Demo") \
        .config("spark.ui.enabled", "true") \
        .config("spark.ui.port", "4040") \
        .config("spark.ui.showConsoleProgress", "true") \
        .config("spark.driver.memory", "1g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
        .master("local[1]") \
        .getOrCreate()
    
    ui_url = "http://localhost:4040"
    
    print(f"✅ Spark Session created successfully!")
    print(f"📊 Spark Version: {spark.version}")
    print(f"🌐 Spark UI available at: {ui_url}")
    
    return spark, ui_url


def run_basic_spark_operations(spark):
    """
    Run basic Spark operations that are visible in the UI
    
    Args:
        spark: SparkSession
    """
    print("\n🔧 Running basic operations visible in Spark UI...")
    
    try:
        # Operation 1: Create simple range DataFrame
        print("\n📊 Operation 1: Creating Range DataFrame")
        range_df = spark.range(1000)
        count1 = range_df.count()
        print(f"✅ Range DataFrame: {count1:,} rows")
        time.sleep(2)
        
        # Operation 2: Simple transformations
        print("\n📈 Operation 2: Simple Transformations")
        transformed_df = range_df.filter(col("id") % 2 == 0) \
                                 .withColumn("doubled", col("id") * 2) \
                                 .withColumn("category", col("id") % 10)
        count2 = transformed_df.count()
        print(f"✅ Filtered DataFrame: {count2:,} rows")
        time.sleep(2)
        
        # Operation 3: Aggregations
        print("\n🔢 Operation 3: Aggregations")
        agg_result = transformed_df.groupBy("category") \
                                  .agg(count("*").alias("count"),
                                       sum("doubled").alias("total"),
                                       avg("doubled").alias("average")) \
                                  .orderBy(desc("total"))
        
        result_count = agg_result.count()
        print(f"✅ Aggregation result: {result_count} categories")
        time.sleep(2)
        
        # Operation 4: Caching demonstration
        print("\n💾 Operation 4: DataFrame Caching")
        cached_df = transformed_df.cache()
        cached_count = cached_df.count()
        print(f"✅ Cached DataFrame: {cached_count:,} rows (check Storage tab!)")
        time.sleep(2)
        
        # Operation 5: SQL operations
        print("\n🔍 Operation 5: SQL Operations")
        transformed_df.createOrReplaceTempView("numbers")
        
        sql_result = spark.sql("""
            SELECT category, 
                   COUNT(*) as count,
                   AVG(doubled) as avg_doubled,
                   MAX(doubled) as max_doubled
            FROM numbers
            GROUP BY category
            ORDER BY category
        """)
        
        sql_count = sql_result.count()
        print(f"✅ SQL query result: {sql_count} rows (check SQL tab!)")
        time.sleep(2)
        
        print("\n✅ All basic operations completed!")
        print("🎯 Check the Spark UI to see:")
        print("   • Jobs tab: 5 completed jobs")
        print("   • Stages tab: Detailed execution information") 
        print("   • Storage tab: Cached DataFrame")
        print("   • SQL tab: SQL query execution plan")
        
    except Exception as e:
        print(f"⚠️ Operation had issues: {e}")
        print("💡 This might be due to Python worker issues, but basic Spark functionality should still work")


def run_taxi_data_demo(spark, data_file):
    """
    Run basic operations on taxi data if available
    
    Args:
        spark: SparkSession
        data_file: Path to taxi data file
    """
    print(f"\n🚖 Loading taxi data from: {data_file}")
    
    try:
        # Load data
        df = spark.read.parquet(data_file)
        print("✅ Data loaded successfully")
        
        # Basic operations that work without Python workers
        print("\n📊 Basic Data Operations:")
        
        # Count records
        total_records = df.count()
        print(f"Total records: {total_records:,}")
        
        # Create SQL view and run basic queries
        df.createOrReplaceTempView("taxi_data")
        
        # Simple SQL operations
        vendor_counts = spark.sql("""
            SELECT VendorID, COUNT(*) as trip_count
            FROM taxi_data
            GROUP BY VendorID
            ORDER BY trip_count DESC
        """)
        
        vendor_results = vendor_counts.collect()
        print("\nTrips by Vendor:")
        for row in vendor_results:
            print(f"  Vendor {row.VendorID}: {row.trip_count:,} trips")
        
        # Revenue analysis
        revenue_sql = spark.sql("""
            SELECT VendorID, 
                   ROUND(SUM(total_amount), 2) as total_revenue,
                   ROUND(AVG(total_amount), 2) as avg_fare
            FROM taxi_data
            WHERE total_amount > 0
            GROUP BY VendorID
            ORDER BY total_revenue DESC
        """)
        
        revenue_results = revenue_sql.collect()
        print("\nRevenue by Vendor:")
        for row in revenue_results:
            print(f"  Vendor {row.VendorID}: ${row.total_revenue:,} total, ${row.avg_fare} avg")
        
        print("\n✅ Taxi data analysis completed!")
        print("🎯 Check SQL tab in UI for query execution plans")
        
    except Exception as e:
        print(f"⚠️ Taxi data analysis had issues: {e}")
        print("💡 Continuing with basic demo...")


def print_spark_ui_usage_guide():
    """Print a concise guide to using the Spark UI"""
    print("\n📚 Quick Spark UI Guide")
    print("=" * 30)
    print("🏠 **Jobs Tab**: View all Spark jobs and their status")
    print("   - Shows job duration, stages, and completion status")
    print("   - Click job links for detailed information")
    print()
    print("📊 **Stages Tab**: Detailed stage execution information")
    print("   - DAG (Directed Acyclic Graph) visualization")
    print("   - Task execution metrics and timing")
    print("   - Identify performance bottlenecks")
    print()
    print("💾 **Storage Tab**: Memory and disk usage for cached data")
    print("   - See what DataFrames/RDDs are cached")
    print("   - Monitor memory usage and spill to disk")
    print()
    print("🔍 **SQL Tab**: SQL query execution and optimization")
    print("   - Physical and logical query plans")
    print("   - Query performance metrics")
    print("   - Catalyst optimizer decisions")
    print()
    print("⚙️ **Environment Tab**: Spark configuration and properties")
    print("   - All configuration settings")
    print("   - System and JVM properties")


def main():
    """
    Main function for simple Spark UI demonstration
    """
    print("🌐 Simple Spark UI Demonstration")
    print("=" * 35)
    
    spark = None
    try:
        # Create Spark session
        spark, ui_url = create_simple_spark_session()
        
        # Print usage guide
        print_spark_ui_usage_guide()
        
        # Try to open UI in browser
        print(f"\n🌐 Opening Spark UI at {ui_url}")
        try:
            webbrowser.open(ui_url)
            print("✅ Spark UI opened in your default browser!")
        except Exception as e:
            print(f"⚠️ Could not auto-open browser: {e}")
            print(f"💡 Manually open: {ui_url}")
        
        # Run basic operations
        run_basic_spark_operations(spark)
        
        # Try taxi data if available
        data_file = "data/yellow_tripdata_2024-01_snappy.parquet"
        if Path(data_file).exists():
            run_taxi_data_demo(spark, data_file)
        else:
            print(f"\n💡 Taxi data not found at {data_file}")
            print("Running basic demo only.")
        
        # Keep application running for UI exploration
        print(f"\n🔄 Keeping Spark application running for UI exploration...")
        print(f"🌐 Spark UI: {ui_url}")
        print("📱 Explore the different tabs while the application is running")
        print("⏰ Press Ctrl+C to stop the application")
        
        try:
            while True:
                time.sleep(10)
                print(".", end="", flush=True)
        except KeyboardInterrupt:
            print("\n🛑 Stopping application...")
    
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        if spark:
            spark.stop()
            print("🔄 Spark session stopped - UI is now closed")
            print("💡 The UI is only available while the Spark application is running")


if __name__ == "__main__":
    main()
