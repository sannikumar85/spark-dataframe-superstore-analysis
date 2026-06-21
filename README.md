<!--
  Spark DataFrame Superstore Analysis
  Author: Sanni Kumar Gupta
  Professional README for Celebal Technologies Data Engineering assignment
-->

# Spark DataFrame Superstore Analysis 🚀

![Cover Image](outputs/screenshots/cover_image.png)

**Author:** Sanni Kumar Gupta

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-%EF%BC%88Spark%EF%BC%89-orange)](https://spark.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.0%2B-yellowgreen)](https://spark.apache.org/)
[![Data Engineering](https://img.shields.io/badge/Data%20Engineering-Project-lightgrey)](#)

---

## Project Overview

This project demonstrates an end-to-end PySpark DataFrame pipeline built for the "Sample - Superstore" dataset. The goal is to showcase practical data engineering skills: efficient data ingestion, schema handling, cleaning, filtering, aggregation and writing durable outputs. The implementation is suitable for a local development environment (Windows) and is intended as a portfolio-quality submission for a Data Engineering assignment at Celebal Technologies.

Why Spark?
- Scalability: Spark can handle larger-than-memory datasets and parallelize operations across cores/nodes.
- Performance: Built-in optimizations (Catalyst, Tungsten) and efficient shuffles for groupBy/aggregation.
- Familiar APIs: DataFrame API makes transformation logic concise and production-friendly.

Business value
- Cleaned, aggregated sales data provides immediate insights for product and region performance, enabling data-driven decisions such as inventory planning and targeted marketing.

---

## Assignment Objectives

- Understand Spark fundamentals and the DataFrame API
- Learn about DataFrame immutability and lazy evaluation
- Data cleaning: trim strings, cast types, fill/drop nulls
- Duplicate detection and removal
- Filtering and conditional selection
- Aggregations (sum, avg, min, max, count)
- GroupBy and multi-dimensional analysis
- Wide transformations and shuffle behavior (repartition/join)
- Schema modifications and column normalization
- Build a complete processing pipeline with CSV inputs and outputs

---

## Dataset Information

| Property | Value |
|---|---:|
| Dataset name | Sample - Superstore.csv |
| Rows (loaded) | 9,994 |
| Columns | 21 |
| Source | Provided for Celebal Technologies assignment |
| Key fields | Order ID, Order Date, Customer ID, Product ID, Category, Region, Sales, Profit |

---

## Project Architecture

```
CSV Dataset
    ↓
Data Loading (Spark CSV reader)
    ↓
Data Cleaning (trim, cast, fillna, dropna)
    ↓
Filtering (category/region/conditions)
    ↓
Aggregations (sum/avg/min/max/count)
    ↓
GroupBy Analysis (Category, Region)
    ↓
Shuffle / Wide Transformations (repartition, joins)
    ↓
Final Output (CSV in outputs/aggregated_data/)
```

---

## Repository Structure

```
Spark-DataFrame-Assignment/
├── data/
│   └── Sample - Superstore.csv
├── notebook/
│   └── Spark_DataFrame_Assignment.ipynb
├── outputs/
│   ├── cleaned_data/
│   ├── aggregated_data/
│   └── screenshots/
├── src/
│   ├── spark_assignment.py
│   └── test_spark.py
├── requirements.txt
└── README.md
```

---

## Spark Operations Implemented (high level)

### Data Loading
- Reading CSV with `header=True` and `inferSchema=True`.

### Data Cleaning
- Remove duplicates with `dropDuplicates()`
- Trim string columns and convert empty strings to NULL
- Cast numeric-like columns to proper numeric types
- Fill or drop missing values for critical columns

### Schema Transformation
- Rename verbose column names to snake_case for consistency

### Filtering
- Category-based filters (e.g., `Category == 'Furniture'`)
- Region-based filters (e.g., `Region == 'West'`)
- Conditional filters (quantity range, sales thresholds)

### Aggregation
- `count()`, `sum()`, `avg()`, `min()`, `max()` across groups

### GroupBy Analysis
- Multi-dimensional aggregation by `Region` and `Category`

### Wide Transformations
- `repartition()` to demonstrate shuffle behavior
- Joins to enrich rows with aggregated metrics

---

## Screenshots & Explanations

All screenshots are in `outputs/screenshots/`. Each image below has a short explanation of what it demonstrates.

### 01 — Spark Session Created
![Spark Session](outputs/screenshots/01_spark_session_created.png)
Shows successful SparkSession creation and a printed message confirming the session is up before data processing begins.

### 02 — Dataset Loaded (rows & columns)
![Dataset Loaded](outputs/screenshots/02_dataset_loaded.png)
Demonstrates CSV load with inferred schema, plus counts of rows and columns (initial ingestion check).

### 03 — Schema Inference
![Schema](outputs/screenshots/03_schema.png)
Displays the inferred schema, field names and data types (including which columns were detected as integer/double/string).

### 04 — First 5 Rows (Sample)
![First 5 Rows](outputs/screenshots/04_first_5_rows.png)
A raw sample of the dataset via `df.show(5, truncate=False)` to verify field values and delimiters.

### 05 — Null Value Check
![Null Checks](outputs/screenshots/05_null_value_check.png)
Shows a column-wise null count to identify missing data and plan for imputations or row drops.

### 06 — Duplicate Removal
![Duplicate Removal](outputs/screenshots/06_duplicate_removal.png)
Verifies whether duplicates exist and confirms `dropDuplicates()` result (rows before/after).

### 07 — Column Rename Confirmation
![Column Rename](outputs/screenshots/07_column_rename.png)
Shows `withColumnRenamed` results: original names converted to snake_case for downstream convenience.

### 08 — Filter: Furniture
![Filter Furniture](outputs/screenshots/08_filter_furniture.png)
Example filter demonstrating a category-specific selection (`Category == 'Furniture'`) and sample rows.

### 09 — Filter: West Region
![Filter West](outputs/screenshots/09_filter_west_region.png)
Example filter selecting rows where `Region == 'West'` to illustrate regional analysis.

### 10 — Aggregation Functions
![Aggregations](outputs/screenshots/10_aggregation_functions.png)
Shows aggregate metrics like total sales, average sales, min/max for quick KPIs.

### 11 — GroupBy: Category
![GroupBy Category](outputs/screenshots/11_groupby_category.png)
Category-level aggregation showing total sales and total profit per Category.

### 12 — GroupBy: Region
![GroupBy Region](outputs/screenshots/12_groupby_region.png)
Region-level aggregation illustrating differences in sales and profit across regions.

### 13 — GroupBy + Filter Condition
![GroupBy Filter](outputs/screenshots/13_groupby_filter_condition.png)
Applies a post-aggregation filter (e.g., `total_sales > 10000`) to surface significant groups.

### 14 — Wide Transformation / Shuffle
![Shuffle](outputs/screenshots/14_wide_transformation_shuffle.png)
Illustrates repartitioning and exchange/hash partitioning in the physical plan — useful to explain shuffle costs.

### 15 — Final Pipeline Summary
![Final Pipeline](outputs/screenshots/15_final_pipeline.png)
Snapshot of the final pipeline steps and a summary of produced outputs.

---

## Key Insights (example)

- Technology category generated the highest sales in this dataset.
- West region shows strong sales performance compared to others.
- No (or very few) duplicate records were present after deduplication.
- Null values were limited and handled with targeted fills or row drops for critical fields.
- Aggregations enabled quick identification of high-performing categories/regions for business decisions.

---

## Code Highlights (snippets)

### Create Spark session
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("SuperstoreAssignment") \
    .getOrCreate()
```

### Read CSV with schema inference
```python
df = spark.read.csv(
    data_path,
    header=True,
    inferSchema=True
)
```

### Drop duplicates and handle nulls
```python
df_clean = df.dropDuplicates()
# Trim string columns and convert empty strings to null
from pyspark.sql import functions as F
str_cols = [c for c, t in df_clean.dtypes if t == 'string']
for c in str_cols:
    df_clean = df_clean.withColumn(c, F.trim(F.when(F.col(c) == "", None).otherwise(F.col(c))))

# Cast numeric columns
from pyspark.sql.types import DoubleType, IntegerType
df_clean = df_clean.withColumn("Sales", F.col("Sales").cast(DoubleType()))
```

### GroupBy aggregation example
```python
agg = df_clean.groupBy('Region', 'Category').agg(
    F.count('*').alias('order_count'),
    F.sum('Sales').alias('total_sales'),
    F.avg('Profit').alias('avg_profit')
)

agg.orderBy(F.desc('total_sales')).show(20, truncate=False)
```

---

## Installation (Windows)

1. Install Java (JDK 11+), then set `JAVA_HOME`.
2. (Windows) Download `winutils.exe` that matches your Hadoop version and place it under `%HADOOP_HOME%\bin`.
3. Create and activate a Python virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

4. Ensure environment variables are set (temporary example):

```powershell
setx JAVA_HOME "C:\\Program Files\\Java\\jdk-11.0.x"
setx HADOOP_HOME "C:\\hadoop"
```

---

## Run the project

Install dependencies and run the main script:

```powershell
pip install -r requirements.txt
python src\spark_assignment.py

# Optional: open the notebook
jupyter notebook notebook\Spark_DataFrame_Assignment.ipynb
```

Outputs are written to `outputs/aggregated_data/region_category_agg/` as CSV part files (script coalesces to a single part file when writing).

---

## Challenges faced

- Java / JDK configuration errors on Windows (common when JAVA_HOME points to JRE instead of JDK)
- `HADOOP_HOME` and obtaining the correct `winutils.exe` for running PySpark on Windows
- Spark CSV writes produce directory of part-files — additional scripting required to produce a single consolidated CSV
- Ensuring schema inference is correct for numeric and date-like fields (casting required)

---

## Learning outcomes

- Practical experience with Spark DataFrames and lazy evaluation
- Data cleaning and schema design for large CSV data
- Performing efficient aggregations and understanding shuffle costs
- Building an end-to-end pipeline capable of producing business-ready outputs

---

## Conclusion

This assignment demonstrates a complete PySpark DataFrame pipeline for the Sample Superstore dataset. It includes robust data cleaning, exploratory filtering, groupBy aggregations and shuffle-aware wide transformations. The code and documentation are prepared for submission to Celebal Technologies as a data engineering assignment and are suitable for inclusion in a recruiter-facing portfolio.

---

---

## 👨‍💻 Author

**Sanni Kumar Gupta**

🎓 B.Tech CSE Student  
🏫 Jodhpur Institute of Engineering & Technology (JIET), Jodhpur  
📊 Aspiring Data Engineer  
⚡ Skilled in Python, PySpark, SQL, Azure Data Factory, and Data Analytics

### Connect With Me

- GitHub: https://github.com/sannikumar85
- LinkedIn: www.linkedin.com/in/sanni-kumar-gupta-95b1112b8

---

⭐ If you found this project useful, please consider giving it a star.

### Made with ❤️ by Sanni Kumar Gupta

© 2026 Sanni Kumar Gupta. All Rights Reserved.

If you'd like, I can now:
- embed smaller thumbnails instead of full-width images in the README, or
- create a `run.bat` to automate the Windows setup and run steps, or
- add a small script to merge Spark part files into a single CSV (convenience utility).
