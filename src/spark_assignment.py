import os
import subprocess
import sys


def check_env():
    java_home = os.environ.get("JAVA_HOME")
    print(f"JAVA_HOME = {java_home}")
    try:
        out = subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True)
        print("java -version output:\n", out)
    except Exception as e:
        print("Unable to run java -version:", e)
    hadoop_home = os.environ.get("HADOOP_HOME")
    print(f"HADOOP_HOME = {hadoop_home}")
    winutils_path = None
    if hadoop_home:
        winutils_path = os.path.join(hadoop_home, "bin", "winutils.exe")
    exists = os.path.exists(winutils_path) if winutils_path else False
    print(f"winutils.exe present: {exists} (checked {winutils_path})")
    print("If JAVA_HOME/HADOOP_HOME or winutils are missing, set them before running this script.")
    sys.stdout.flush()


def main():
    check_env()
    # import pyspark after printing environment diagnostics to avoid early JVM launch
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType

    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("SuperstoreAssignment") \
        .getOrCreate()

    data_path = os.path.join(os.path.dirname(__file__), "../data/Sample - Superstore.csv")

    df = spark.read.csv(
        data_path,
        header=True,
        inferSchema=True
    )

    print("Initial schema:")
    df.printSchema()
    print("Initial sample:")
    df.show(5, truncate=False)

    # Basic cleaning
    # 1) Drop exact duplicates
    df_clean = df.dropDuplicates()

    # 2) Trim string columns and convert empty strings to null
    str_cols = [c for c, t in df_clean.dtypes if t == 'string']
    for c in str_cols:
        df_clean = df_clean.withColumn(c, F.trim(F.when(F.col(c) == "", None).otherwise(F.col(c))))

    # 3) Cast numeric columns to appropriate types
    df_clean = df_clean.withColumn("Sales", F.col("Sales").cast(DoubleType()))
    df_clean = df_clean.withColumn("Quantity", F.col("Quantity").cast(IntegerType()))
    df_clean = df_clean.withColumn("Discount", F.col("Discount").cast(DoubleType()))
    df_clean = df_clean.withColumn("Profit", F.col("Profit").cast(DoubleType()))

    # 4) Handle missing values: fill discount with 0, drop rows missing critical fields
    df_clean = df_clean.fillna({"Discount": 0.0})
    critical_cols = ["Order ID", "Sales", "Quantity", "Profit", "Category", "Region"]
    df_clean = df_clean.dropna(subset=critical_cols)

    print("After cleaning - schema and sample:")
    df_clean.printSchema()
    df_clean.show(5, truncate=False)

    # Rename columns to snake_case for convenience
    rename_map = {
        'Row ID': 'row_id',
        'Order ID': 'order_id',
        'Order Date': 'order_date',
        'Ship Date': 'ship_date',
        'Ship Mode': 'ship_mode',
        'Customer ID': 'customer_id',
        'Customer Name': 'customer_name',
        'Postal Code': 'postal_code',
        'Product ID': 'product_id',
        'Product Name': 'product_name'
    }
    for old, new in rename_map.items():
        if old in df_clean.columns:
            df_clean = df_clean.withColumnRenamed(old, new)

    # Example filters
    # Filter by category and region
    df_furniture_west = df_clean.filter((F.col('Category') == 'Furniture') & (F.col('Region') == 'West'))
    print("Furniture in West sample:")
    df_furniture_west.show(5, truncate=False)

    # Filter by quantity range (example of condition)
    df_qty_range = df_clean.filter((F.col('Quantity') >= 1) & (F.col('Quantity') <= 10))
    print("Quantity between 1 and 10 - count:")
    print(df_qty_range.count())

    # Aggregations: group by Region and Category
    agg = df_clean.groupBy('Region', 'Category').agg(
        F.count('*').alias('order_count'),
        F.sum('Sales').alias('total_sales'),
        F.avg('Profit').alias('avg_profit'),
        F.min('Sales').alias('min_sales'),
        F.max('Sales').alias('max_sales')
    )

    print("Aggregated (Region, Category) top 20:")
    agg.orderBy(F.desc('total_sales')).show(20, truncate=False)

    # Filter aggregated results where total_sales > 10000
    agg_filtered = agg.filter(F.col('total_sales') > 10000)
    print("Aggregates with total_sales > 10000:")
    agg_filtered.show(truncate=False)

    # Demonstrate wide transformation effect: repartition before a join (causes shuffle on group keys)
    agg_repart = agg.repartition(4, 'Region')

    # Example of joining aggregated data back to cleaned frame (wide transformation + shuffle)
    joined = df_clean.join(agg_repart, on=['Region', 'Category'], how='left')
    print("Joined sample (clean rows enriched with aggregates):")
    joined.select('order_id', 'Region', 'Category', 'total_sales', 'order_count').show(5, truncate=False)

    # Write aggregated output to CSV
    out_dir = os.path.join(os.path.dirname(__file__), "../outputs/aggregated_data/region_category_agg")
    (agg_coalesce := agg.coalesce(1)).write.mode('overwrite').option('header', True).csv(out_dir)
    print(f"Wrote aggregated output to {out_dir}")

    # Quick insights
    total_rows = df_clean.count()
    total_sales = df_clean.select(F.sum('Sales')).collect()[0][0]
    print(f"Total cleaned rows: {total_rows}")
    print(f"Total sales (cleaned data): {total_sales}")

    spark.stop()


if __name__ == '__main__':
    main()
