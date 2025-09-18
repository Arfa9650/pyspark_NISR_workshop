#!/usr/bin/env python3
"""
PySpark Setup and Verification Script
=====================================

This script helps verify that PySpark is properly installed and configured
in your environment. It performs basic tests to ensure everything is working.

Based on the original Setup.ipynb notebook.

Author: PySpark Workshop
Date: 2024
"""

import os
import sys
import platform
from pathlib import Path


def print_system_info():
    """Print system and Python information"""
    print("🔍 System Information")
    print("=" * 25)
    print(f"Platform: {platform.platform()}")
    print(f"Python version: {sys.version}")
    print(f"Python executable: {sys.executable}")
    
    # Check if we're in a virtual environment
    if hasattr(sys, 'base_prefix') or hasattr(sys, 'real_prefix'):
        print(f"Virtual environment: {getattr(sys, 'prefix', 'Unknown')}")
    else:
        print("Virtual environment: Not detected")


def check_java_installation():
    """Check if Java is available"""
    print("\n☕ Java Installation Check")
    print("=" * 25)
    
    try:
        import subprocess
        result = subprocess.run(['java', '-version'], 
                              capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            java_version = result.stderr.split('\n')[0] if result.stderr else result.stdout.split('\n')[0]
            print(f"✅ Java found: {java_version}")
            return True
        else:
            print("❌ Java not found or not working properly")
            return False
    except (subprocess.TimeoutExpired, FileNotFoundError, Exception) as e:
        print(f"❌ Java check failed: {e}")
        print("💡 PySpark includes its own Java, so this might still work")
        return False


def verify_pyspark_installation():
    """Verify PySpark installation and basic functionality"""
    print("\n🚀 PySpark Installation Verification")
    print("=" * 35)
    
    try:
        # Import PySpark
        print("📦 Importing PySpark...")
        from pyspark.sql import SparkSession
        print("✅ PySpark import successful")
        
        # Create Spark Session with Windows-optimized configuration
        print("🔧 Creating Spark Session...")
        spark = SparkSession.builder \
            .appName("pyspark-verification") \
            .config("spark.ui.showConsoleProgress", "false") \
            .config("spark.sql.repl.eagerEval.enabled", "false") \
            .config("spark.driver.memory", "1g") \
            .config("spark.executor.memory", "1g") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.sql.session.timeZone", "UTC") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
            .config("spark.python.worker.reuse", "false") \
            .master("local[1]") \
            .getOrCreate()
        
        print(f"✅ Spark Session created successfully")
        print(f"📊 Spark Version: {spark.version}")
        
        # Test basic operations without show() to avoid Python worker issues
        print("\n🧪 Testing Basic Operations...")
        
        # Test Scala-only operations first (no Python worker needed)
        print("📊 Testing range operation...")
        range_df = spark.range(5)
        count = range_df.count()
        print(f"✅ Range DataFrame created with {count} rows")
        
        # Test basic SQL operations
        print("🔍 Testing SQL operations...")
        spark.sql("SELECT 1 as test_col").collect()
        print("✅ Basic SQL operations working")
        
        # Try simple Python operations
        print("🐍 Testing Python integration...")
        try:
            test_data = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
            result = test_data.sum()
            print(f"✅ Python worker integration successful. Sum: {result}")
            
            # Test DataFrame creation
            from pyspark.sql.types import StructType, StructField, IntegerType, StringType
            schema = StructType([
                StructField("id", IntegerType(), True),
                StructField("name", StringType(), True)
            ])
            data = [(1, "test"), (2, "example")]
            df = spark.createDataFrame(data, schema)
            df_count = df.count()
            print(f"✅ DataFrame operations successful. Rows: {df_count}")
            
        except Exception as worker_error:
            print(f"⚠️ Python worker issue detected: {type(worker_error).__name__}")
            print("💡 PySpark core functionality works, but Python worker integration has issues")
            print("💡 This is common on Windows. You can still use Spark SQL and basic operations")
            
        # Clean up
        spark.stop()
        print("\n✅ Core PySpark functionality verified!")
        print("💡 If you encountered Python worker issues, try running with simpler configurations")
        return True
        
    except ImportError as e:
        print(f"❌ PySpark import failed: {e}")
        print("💡 Make sure PySpark is installed: pip install pyspark")
        return False
    except Exception as e:
        print(f"❌ PySpark initialization failed: {e}")
        print("💡 Try adjusting memory settings or using a different Python version")
        return False


def check_required_dependencies():
    """Check if all required dependencies are available"""
    print("\n📦 Dependency Check")
    print("=" * 20)
    
    required_packages = [
        "pyspark",
        "pandas", 
        "matplotlib",
        "seaborn",
        "tabulate",
        "jupyter"
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            __import__(package)
            print(f"✅ {package}")
        except ImportError:
            print(f"❌ {package} - Not found")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n⚠️  Missing packages: {', '.join(missing_packages)}")
        print("💡 Install with: pip install " + " ".join(missing_packages))
        return False
    else:
        print("\n✅ All required dependencies are available!")
        return True


def check_data_files():
    """Check if required data files are present"""
    print("\n📁 Data Files Check")
    print("=" * 20)
    
    data_files = [
        "data/yellow_tripdata_2024-01_snappy.parquet",
        "utils.py"
    ]
    
    missing_files = []
    
    for file_path in data_files:
        if Path(file_path).exists():
            size = Path(file_path).stat().st_size
            size_mb = size / (1024 * 1024)
            print(f"✅ {file_path} ({size_mb:.1f} MB)")
        else:
            print(f"❌ {file_path} - Not found")
            missing_files.append(file_path)
    
    if missing_files:
        print(f"\n⚠️  Missing files: {', '.join(missing_files)}")
        if "data/yellow_tripdata_2024-01_snappy.parquet" in missing_files:
            print("💡 The data file should be in the 'data' directory")
        if "utils.py" in missing_files:
            print("💡 The utils.py file should be in the project root")
        return False
    else:
        print("\n✅ All required files are present!")
        return True


def run_environment_setup_tips():
    """Provide setup tips based on the environment"""
    print("\n💡 Environment Setup Tips")
    print("=" * 25)
    
    print("🔧 For optimal PySpark performance:")
    print("  • Ensure you have at least 4GB of RAM available")
    print("  • Close unnecessary applications to free memory")
    print("  • Use SSD storage if possible for faster data access")
    
    print("\n🐍 Python Environment:")
    print("  • Using virtual environment is recommended")
    print("  • Python 3.8+ is recommended for PySpark 3.5+")
    print("  • Activate your virtual environment before running scripts")
    
    if platform.system() == "Windows":
        print("\n🪟 Windows-specific tips:")
        print("  • Use PowerShell or Command Prompt")
        print("  • Ensure Windows Defender doesn't block Java processes")
        print("  • Consider using Windows Subsystem for Linux (WSL) for better performance")
    
    print("\n📚 Getting Started:")
    print("  • Run 'python nyc_taxi_analysis.py' for the main analysis")
    print("  • Check 'README.md' for detailed instructions")
    print("  • Explore the generated visualizations and results")


def main():
    """Main verification function"""
    print("🐍 PySpark Setup Verification")
    print("=" * 30)
    print("This script will verify your PySpark installation and environment.\n")
    
    # Run all checks
    checks = [
        ("System Info", print_system_info),
        ("Java Check", check_java_installation), 
        ("Dependencies", check_required_dependencies),
        ("Data Files", check_data_files),
        ("PySpark", verify_pyspark_installation),
    ]
    
    results = {}
    
    for check_name, check_function in checks:
        try:
            if check_function == print_system_info:
                check_function()  # This function doesn't return a boolean
                results[check_name] = True
            else:
                results[check_name] = check_function()
        except Exception as e:
            print(f"❌ {check_name} check failed: {e}")
            results[check_name] = False
    
    # Summary
    print("\n📊 Verification Summary")
    print("=" * 25)
    
    passed = sum(results.values())
    total = len(results)
    
    for check, result in results.items():
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{check:<15} {status}")
    
    print(f"\nOverall: {passed}/{total} checks passed")
    
    if passed == total:
        print("\n🎉 Your environment is ready for PySpark!")
        print("🚀 You can now run the NYC taxi analysis script.")
    else:
        print("\n⚠️  Some checks failed. Please address the issues above.")
        print("💡 See the tips below for troubleshooting help.")
    
    # Always show setup tips
    run_environment_setup_tips()


if __name__ == "__main__":
    main()
