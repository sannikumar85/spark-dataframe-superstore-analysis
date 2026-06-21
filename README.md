# Spark DataFrame Assignment

![Project Cover](outputs/screenshots/cover_image.png)

Author
------
Sanni Kumar Gupta

Overview
--------
This repository demonstrates a PySpark data pipeline applied to the "Sample - Superstore" dataset. It shows how to load CSV data into Spark, inspect and clean it, run filtering and aggregations, and write outputs into CSV files. The main, runnable implementation lives in `src/spark_assignment.py` and an exploratory notebook is available at `notebook/Spark_DataFrame_Assignment.ipynb`.

Repository layout (actual files)
--------------------------------
```
e:/celabal/Spark-DataFrame-Assignment/
├─ data/
│  └─ Sample - Superstore.csv
├─ notebook/
│  └─ Spark_DataFrame_Assignment.ipynb
├─ outputs/
│  ├─ aggregated_data/                  # Aggregation output is written here (folder with CSV parts)
│  ├─ cleaned_data/                     # (optional) location for cleaned CSV output
│  └─ screenshots/                      # Screenshots used in documentation
│     ├─ cover_image.png
│     ├─ 01_spark_session_created.png
│     ├─ 02_dataset_loaded.png
│     ├─ 03_schema.png
│     ├─ 04_first_5_rows.png
│     ├─ 05_null_value_check.png
│     ├─ 06_duplicate_removal.png
│     ├─ 07_column_rename.png
│     ├─ 08_filter_furniture.png
│     ├─ 09_filter_west_region.png
│     ├─ 10_aggregation_functions.png
│     ├─ 11_groupby_category.png
│     ├─ 12_groupby_region.png
│     ├─ 13_groupby_filter_condition.png
│     ├─ 14_wide_transformation_shuffle.png
│     └─ 15_final_pipeline.png
├─ src/
│  └─ spark_assignment.py               # Main PySpark script
├─ test_spark.py                        # Basic checks (optional)
└─ requirements.txt                     # Python dependencies
```

What the main script (`src/spark_assignment.py`) does
----------------------------------------------------
- Prints environment diagnostics (JAVA_HOME, HADOOP_HOME, presence of winutils.exe) before importing PySpark.
- Starts a SparkSession with master `local[*]` and app name `SuperstoreAssignment`.
- Loads the CSV from `data/Sample - Superstore.csv` with `header=True, inferSchema=True`.
- Shows schema and sample rows, then performs cleaning steps:
	- Drops exact duplicates
	- Trims string columns and converts empty strings to null
	- Casts numeric columns (Sales, Quantity, Discount, Profit) to appropriate types
	- Fills Discount nulls with 0.0 and drops rows missing critical fields
	- Renames some columns to snake_case (e.g. `Row ID` -> `row_id`, `Order ID` -> `order_id`)
- Demonstrates filters (Furniture in West, quantity ranges).
- Runs aggregations grouped by `Region` and `Category` and writes the aggregated result to:
	- `outputs/aggregated_data/region_category_agg/` (CSV files, coalesced to 1 file)

Requirements
------------
Content of `requirements.txt` in this repository:

```
pyspark
pandas
jupyter
```

Note: A working Java runtime is required for PySpark. On Windows you may also need a Hadoop winutils binary and appropriate `HADOOP_HOME` configured. The script prints environment diagnostics to help.

How to run (Windows-focused)
----------------------------
1. Create and activate a virtual environment and install dependencies:

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

2. Ensure Java is available and environment variables are set (Windows example):

```powershell
# set these permanently in System Properties or for the current session
setx JAVA_HOME "C:\\Program Files\\Java\\jdk-11.0.x"
setx HADOOP_HOME "C:\\hadoop"
# Place winutils.exe in %HADOOP_HOME%\\bin (only needed on some Windows Spark setups)
```

3. Run the pipeline script:

```powershell
python src\\spark_assignment.py
```

4. Open the notebook for interactive exploration (optional):

```powershell
jupyter notebook notebook\\Spark_DataFrame_Assignment.ipynb
```

Outputs produced
----------------
- Aggregated CSV files under `outputs/aggregated_data/region_category_agg/` (Spark writes part files; the script coalesces to one part file).
- (Optional) cleaned dataset can be written to `outputs/cleaned_data/` by modifying the script.

Screenshots (what each file documents)
-------------------------------------
- `cover_image.png` — Project cover/banner used in the README
- `01_spark_session_created.png` — Spark session started message
- `02_dataset_loaded.png` — Rows and columns after loading dataset
- `03_schema.png` — Inferred schema printed by `df.printSchema()`
- `04_first_5_rows.png` — `df.show(5, truncate=False)` sample
- `05_null_value_check.png` — null counts per column (inspection)
- `06_duplicate_removal.png` — check showing duplicate removal results
- `07_column_rename.png` — column rename to snake_case confirmation
- `08_filter_furniture.png` — filtered rows where Category == Furniture
- `09_filter_west_region.png` — filtered rows where Region == West
- `10_aggregation_functions.png` — aggregation examples (sum/avg/min/max)
- `11_groupby_category.png` — groupBy Category aggregation
- `12_groupby_region.png` — groupBy Region aggregation
- `13_groupby_filter_condition.png` — aggregated filter examples (e.g., total_sales > threshold)
- `14_wide_transformation_shuffle.png` — screenshot illustrating repartition/join (shuffle)
- `15_final_pipeline.png` — final pipeline summary / outputs

Notes & troubleshooting
-----------------------
- If the script fails with JVM errors, confirm Java is installed and `JAVA_HOME` points to a JDK, not a JRE.
- On Windows, Spark sometimes requires `winutils.exe` in `HADOOP_HOME\\bin`. The script prints the path it checks.
- If output CSV isn't a single file, look inside the target directory (Spark writes part files). The script attempts to coalesce to one part but still writes into a directory.

Contact
-------
Author: Sanni Kumar Gupta

Screenshots gallery
-------------------
Below is a quick visual gallery of the key outputs and stages from the pipeline. Images are stored in `outputs/screenshots/`.

<!-- Use medium width for readability in GitHub README -->
<table>
	<tr>
		<td align="center"><img src="outputs/screenshots/cover_image.png" alt="Cover" width="420"/><br/><strong>Cover Image</strong></td>
		<td align="center"><img src="outputs/screenshots/01_spark_session_created.png" alt="Spark session" width="420"/><br/><strong>Spark session started</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/02_dataset_loaded.png" alt="Dataset loaded" width="420"/><br/><strong>Dataset loaded (rows & cols)</strong></td>
		<td align="center"><img src="outputs/screenshots/03_schema.png" alt="Schema" width="420"/><br/><strong>Inferred schema</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/04_first_5_rows.png" alt="First rows" width="420"/><br/><strong>First 5 rows (sample)</strong></td>
		<td align="center"><img src="outputs/screenshots/05_null_value_check.png" alt="Null checks" width="420"/><br/><strong>Null value inspection</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/06_duplicate_removal.png" alt="Dedup" width="420"/><br/><strong>Duplicate removal check</strong></td>
		<td align="center"><img src="outputs/screenshots/07_column_rename.png" alt="Rename" width="420"/><br/><strong>Column rename confirmation</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/08_filter_furniture.png" alt="Filter furniture" width="420"/><br/><strong>Filter: Furniture</strong></td>
		<td align="center"><img src="outputs/screenshots/09_filter_west_region.png" alt="Filter west" width="420"/><br/><strong>Filter: West region</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/10_aggregation_functions.png" alt="Aggregations" width="420"/><br/><strong>Aggregation functions (sum/avg/min/max)</strong></td>
		<td align="center"><img src="outputs/screenshots/11_groupby_category.png" alt="GroupBy category" width="420"/><br/><strong>GroupBy: Category</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/12_groupby_region.png" alt="GroupBy region" width="420"/><br/><strong>GroupBy: Region</strong></td>
		<td align="center"><img src="outputs/screenshots/13_groupby_filter_condition.png" alt="Agg filter" width="420"/><br/><strong>Aggregates with filter</strong></td>
	</tr>
	<tr>
		<td align="center"><img src="outputs/screenshots/14_wide_transformation_shuffle.png" alt="Shuffle" width="420"/><br/><strong>Wide transformation / shuffle</strong></td>
		<td align="center"><img src="outputs/screenshots/15_final_pipeline.png" alt="Final pipeline" width="420"/><br/><strong>Final pipeline summary</strong></td>
	</tr>
</table>

Design and tone
---------------
I made the README factual and professional — if you'd like a shorter project summary (for a portfolio) or a longer walkthrough with code snippets and links to notebook cells, I can add that next.


