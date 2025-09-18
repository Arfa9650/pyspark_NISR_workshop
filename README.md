# 🗽 NYC Taxi Data Analysis with PySpark

A comprehensive data processing and analysis workshop using Apache Spark (PySpark) with NYC Yellow Taxi Trip Data. This project demonstrates scalable big data analytics, machine learning, visualization techniques, and includes **Spark Web UI monitoring**.

## 📊 Overview

This workshop covers:
- **Data Exploration & Cleaning**: Handle missing values, duplicates, and inconsistent data
- **Spark DataFrames**: Advanced operations, aggregations, and transformations
- **Spark SQL**: Complex queries and analytics using SQL syntax
- **User Defined Functions (UDFs)**: Custom business logic implementation
- **Machine Learning**: Linear Regression and Decision Tree models
- **Data Visualization**: Statistical plots and trend analysis
- **Time-series Analysis**: Temporal patterns and seasonality
- **🌐 Spark Web UI**: Real-time monitoring and job visualization

## 🚀 Quick Start

### Prerequisites
- Python 3.8 or higher
- At least 4GB of RAM
- 2GB of free disk space
- Web browser for Spark UI

### Installation

1. **Clone/Navigate to the project directory:**
   ```bash
   cd pyspark_workshop_NISR
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python -m venv venv
   
   # On Windows:
   .\venv\Scripts\activate
   
   # On macOS/Linux:
   source venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Verify installation:**
   ```bash
   python pyspark_setup_verification.py
   ```

### Running the Analysis

**Basic Analysis:**
```bash
python nyc_taxi_analysis.py
```

**With Enhanced Spark UI Demonstration:**
```bash
python spark_ui_demo.py
```

**🌐 Spark Web UI**: Both scripts enable the Spark Web UI at `http://localhost:4040` for real-time monitoring and visualization of your Spark jobs!

## 📁 Project Structure

```
pyspark_workshop_NISR/
├── 📊 data/
│   ├── yellow_tripdata_2024-01_snappy.parquet  # NYC taxi trip data
│   └── data_dictionary_trip_records_yellow.pdf  # Data documentation
├── 🐍 Scripts/
│   ├── nyc_taxi_analysis.py                    # Main analysis script
│   ├── spark_ui_demo.py                        # Spark UI demonstration
│   ├── pyspark_setup_verification.py           # Environment verification
│   └── utils.py                                # Helper functions
├── 📓 Original Notebooks/
│   ├── NYC_With_Spark.ipynb                    # Original analysis notebook
│   └── Setup.ipynb                             # Setup instructions notebook
├── 🔧 Environment/
│   ├── requirements.txt                        # Python dependencies
│   ├── venv/                                   # Virtual environment
│   └── pyspark_env/                           # Original conda environment
├── 📋 README.md                               # This file
└── 📁 Output/
    ├── spark-logs/                            # Spark event logs
    └── *.png                                  # Generated visualizations
```

## 🌐 Spark Web UI Features

The **Spark Web UI** provides real-time monitoring and visualization of your Spark applications:

### 🏠 **Jobs Tab**
- Monitor all Spark jobs with status, duration, and progress
- Click on job descriptions to see detailed stage information
- View succeeded/failed/running jobs in real-time

### 📊 **Stages Tab**
- **DAG Visualization**: See task dependencies as a directed graph
- Task metrics including shuffle read/write and execution time
- Click on stage descriptions for task-level details
- Identify performance bottlenecks

### 💾 **Storage Tab**
- Information about cached/persisted DataFrames and RDDs
- Memory usage, disk usage, and partition information
- Monitor what data is cached in memory vs spilled to disk

### 🔍 **SQL Tab**
- **Query Execution Plans**: Both physical and logical plans
- Query execution DAG with timing information
- Row count statistics and optimization details
- Perfect for SQL query performance tuning

### ⚙️ **Environment Tab**
- All Spark configuration settings
- System properties and classpath information
- JVM and system environment details

### 🚀 **Using the Spark UI**

1. **Start any analysis script** - the UI will be available at `http://localhost:4040`
2. **Open your web browser** and navigate to the URL
3. **Monitor in real-time** as your Spark jobs execute
4. **Explore different tabs** to understand your application's behavior
5. **Debug performance issues** using stage and task details

Example with the UI demo:
```bash
python spark_ui_demo.py
# The script will:
# 1. Start Spark with UI enabled
# 2. Automatically open your browser to the UI
# 3. Run various jobs that create interesting visualizations
# 4. Keep running so you can explore the UI
```

## 🎯 Features & Learning Objectives

### 1. Data Processing Pipeline
- **Loading**: Read large Parquet files efficiently
- **Cleaning**: Handle nulls, duplicates, and invalid records
- **Transformation**: Type casting and data standardization
- **Validation**: Ensure data consistency and logical constraints

### 2. Spark DataFrames Operations
```python
# Example operations covered
df.groupBy("VendorID").agg(sum("total_amount"))
df.filter((col("trip_distance") > 10) & (col("tip_amount") > 10))
df.withColumn("hour", hour("tpep_pickup_datetime"))
```

### 3. Advanced Analytics
- **Aggregations**: Revenue analysis by vendor, time, location
- **Window Functions**: Ranking and partitioned operations
- **Statistical Analysis**: Correlation, distributions, outlier detection

### 4. Machine Learning Pipeline
- **Feature Engineering**: Vector assembly and scaling
- **Model Training**: Linear Regression and Decision Trees
- **Evaluation**: RMSE, R², and model comparison
- **Prediction**: Fare estimation based on trip characteristics

### 5. Visualization & Monitoring
- Trip distance distributions
- Hourly demand patterns
- Fare vs. distance relationships
- **Real-time job monitoring via Spark UI**
- DAG visualization for complex operations

## 🔍 Dataset Information

**NYC Yellow Taxi Trip Data** includes:
- **Temporal Data**: Pickup/dropoff timestamps
- **Geographic Data**: Location IDs for pickup/dropoff zones
- **Trip Metrics**: Distance, duration, passenger count
- **Financial Data**: Fare, tips, taxes, total amount
- **Service Info**: Vendor ID, rate codes, payment types

**Size**: ~2.9 million records for January 2024
**Format**: Parquet (optimized for Spark)
**Source**: NYC Taxi & Limousine Commission

## 🛠️ Technical Architecture

### Spark Configuration
- **Execution Mode**: Local cluster simulation
- **Memory**: 2GB executor memory, 2GB driver memory
- **Cores**: 2-4 cores for local execution
- **UI**: Enabled on port 4040 with event logging
- **Optimizations**: Adaptive query execution enabled

### Performance Features
- **Lazy Evaluation**: Operations optimized through Catalyst
- **Columnar Storage**: Efficient Parquet processing
- **Memory Management**: Automated garbage collection
- **Parallelization**: Multi-core processing utilization
- **Real-time Monitoring**: Spark UI for performance insights

## 📈 Analysis Results Preview

### Key Insights Discovered:
- **Peak Hours**: 5-7 PM shows highest trip volume
- **Average Trip**: 3.3 miles, $27.41 fare
- **Vendor Performance**: Vendor 2 handles ~78% of trips
- **ML Performance**: Decision Tree achieves 88.8% R² accuracy
- **Seasonal Patterns**: Weekend vs. weekday demand variations

### Spark UI Insights:
- **Job Performance**: Monitor execution time and resource usage
- **Bottleneck Identification**: Find slow stages and optimize
- **Memory Usage**: Track caching efficiency and spill metrics
- **SQL Optimization**: Visualize query plans and optimizations

## 🔧 Advanced Usage

### Custom Spark Configuration for UI
```python
spark = SparkSession.builder \
    .appName("custom-analysis") \
    .config("spark.ui.enabled", "true") \
    .config("spark.ui.port", "4040") \
    .config("spark.eventLog.enabled", "true") \
    .config("spark.eventLog.dir", "./spark-logs") \
    .getOrCreate()
```

### Monitoring Multiple Applications
- Use different ports (4040, 4041, 4042, etc.) for multiple Spark apps
- Enable event logging to review completed applications
- Use Spark History Server for offline analysis

### Performance Tuning with UI
- Monitor **shuffle operations** in the Stages tab
- Check **memory usage** in the Storage tab
- Analyze **SQL query plans** in the SQL tab
- Identify **slow tasks** and optimize accordingly

## 🐛 Troubleshooting

### Common Issues

**"Java not found" Error:**
```bash
# PySpark includes Java, but you can install separately:
# Windows: Download from Oracle or use chocolatey
choco install openjdk17

# macOS: Use Homebrew
brew install openjdk@17

# Ubuntu/Debian:
sudo apt install openjdk-17-jdk
```

**Spark UI Not Loading:**
- Check if port 4040 is available
- Try different port: `.config("spark.ui.port", "4041")`
- Ensure firewall isn't blocking the port
- Verify Spark session is running

**Memory Issues:**
- Reduce sample sizes in analysis functions
- Lower executor memory in Spark configuration
- Close other applications to free RAM
- Monitor memory usage in Storage tab

**Python Worker Issues (Windows):**
- Use single-core mode: `.master("local[1]")`
- Disable Arrow: `.config("spark.sql.execution.arrow.pyspark.enabled", "false")`
- Set worker reuse: `.config("spark.python.worker.reuse", "false")`

### Performance Optimization
```python
# For larger datasets, tune these parameters:
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
```

### UI Debugging Tips
- **Jobs failing?** Check the Stages tab for error details
- **Slow performance?** Look for data skew in task durations
- **High memory usage?** Monitor the Storage tab for spill metrics
- **Complex queries?** Use SQL tab to understand query plans

## 📚 Learning Resources

### Next Steps
1. **Spark Streaming**: Real-time data processing with UI monitoring
2. **MLlib Advanced**: Ensemble models with pipeline visualization
3. **Cluster Deployment**: YARN, Kubernetes with centralized UI
4. **Delta Lake**: ACID transactions with enhanced monitoring

### Recommended Reading
- [Spark SQL Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Spark UI Monitoring Guide](https://spark.apache.org/docs/latest/monitoring.html)
- [MLlib Documentation](https://spark.apache.org/docs/latest/ml-guide.html)
- [Performance Tuning](https://spark.apache.org/docs/latest/tuning.html)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Test Spark UI integration
5. Submit a pull request with detailed description

## 📄 License

This project is for educational purposes. The NYC taxi data is publicly available through the NYC Taxi & Limousine Commission.

## 🙏 Acknowledgments

- NYC Taxi & Limousine Commission for providing the dataset
- Apache Spark community for the excellent documentation and UI tools
- The open-source Python data science ecosystem

---

## 🚀 Getting Started Checklist

- [ ] Python 3.8+ installed
- [ ] Virtual environment created and activated
- [ ] Dependencies installed (`pip install -r requirements.txt`)
- [ ] Environment verification passed (`python pyspark_setup_verification.py`)
- [ ] Data files present in `data/` directory
- [ ] **Spark UI accessible at http://localhost:4040**
- [ ] Main analysis executed (`python nyc_taxi_analysis.py`)
- [ ] **Spark UI demo explored (`python spark_ui_demo.py`)**
- [ ] Visualizations and monitoring results reviewed

**Happy analyzing with Spark UI monitoring! 🎉**

---

*For questions or issues, please check the troubleshooting section or create an issue in the repository. Don't forget to explore the Spark Web UI for deeper insights into your data processing!*
