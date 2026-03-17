"""
PySpark script: Read all XLS / XLSX files from a directory and load each
file-type's data into its own Delta table using a MERGE (upsert) strategy.

Tables produced
---------------
  delta_output/sales_delta      ← from all .xls  files
  delta_output/employees_delta  ← from all .xlsx files

Loading strategy: MERGE (upsert)
---------------------------------
  • Idempotent – safe to re-run; no duplicate rows.
  • Matched rows are updated; unmatched rows are inserted.
  • Merge key = (source_file, sheet_name, <domain primary key>)
    - XLS  PK : order_id
    - XLSX PK : employee_id
  • Audit columns (source_file, sheet_name, file_type, ingested_at) are
    added to every row so lineage is always traceable.

Requirements (pip)
------------------
  pyspark==3.5.*  delta-spark==3.2.*  pandas  openpyxl  xlrd==1.2.*
"""

import os
import glob
from datetime import datetime

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
)
from delta.tables import DeltaTable

# ── Configuration ─────────────────────────────────────────────────────────────

EXCEL_DIR    = "sample_excel_files"   # folder containing .xls / .xlsx files
DELTA_OUTPUT = "delta_output"         # local Delta table root

XLS_TABLE_PATH  = f"{DELTA_OUTPUT}/sales_delta"
XLSX_TABLE_PATH = f"{DELTA_OUTPUT}/employees_delta"

# Merge keys per file type  (must uniquely identify a business row)
XLS_MERGE_KEY  = ["source_file", "sheet_name", "order_id"]
XLSX_MERGE_KEY = ["source_file", "sheet_name", "employee_id"]

# ── Schemas ───────────────────────────────────────────────────────────────────

# Audit fields appended to every row
AUDIT_FIELDS = [
    StructField("source_file", StringType(), True),
    StructField("sheet_name",  StringType(), True),
    StructField("file_type",   StringType(), True),
    StructField("ingested_at", StringType(), True),
]

XLS_SCHEMA = StructType([
    StructField("order_id",   StringType(),  True),
    StructField("product",    StringType(),  True),
    StructField("quantity",   IntegerType(), True),
    StructField("unit_price", DoubleType(),  True),
    StructField("order_date", StringType(),  True),
    StructField("region",     StringType(),  True),
] + AUDIT_FIELDS)

XLSX_SCHEMA = StructType([
    StructField("employee_id", StringType(), True),
    StructField("name",        StringType(), True),
    StructField("department",  StringType(), True),
    StructField("salary",      DoubleType(), True),
    StructField("hire_date",   StringType(), True),
    StructField("status",      StringType(), True),
] + AUDIT_FIELDS)

# ── Spark session ─────────────────────────────────────────────────────────────

def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("ExcelToDelta")
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # keep local runs quiet
        .config("spark.driver.memory", "2g")
        .master("local[*]")
        .getOrCreate()
    )

# ── Excel reading ─────────────────────────────────────────────────────────────

def read_excel_file(file_path: str) -> list[tuple[str, pd.DataFrame]]:
    """Return [(sheet_name, dataframe), ...] for every sheet in the file."""
    ext = os.path.splitext(file_path)[1].lower()
    engine = "xlrd" if ext == ".xls" else "openpyxl"
    xl = pd.ExcelFile(file_path, engine=engine)
    return [(sheet, xl.parse(sheet)) for sheet in xl.sheet_names]


def add_audit_columns(
    df: pd.DataFrame,
    source_file: str,
    sheet_name: str,
    file_type: str,
) -> pd.DataFrame:
    df = df.copy()
    df["source_file"] = os.path.basename(source_file)
    df["sheet_name"]  = sheet_name
    df["file_type"]   = file_type
    df["ingested_at"] = datetime.utcnow().isoformat(timespec="seconds")
    return df

# ── Merge (upsert) strategy ───────────────────────────────────────────────────

def merge_into_delta(
    spark: SparkSession,
    new_df,               # Spark DataFrame
    table_path: str,
    merge_keys: list[str],
    schema,
) -> None:
    """
    MERGE strategy:
      - If Delta table does not exist → create it (first load).
      - If it exists → MERGE on merge_keys:
          MATCHED     → UPDATE all columns
          NOT MATCHED → INSERT
    This makes every run fully idempotent.
    """
    os.makedirs(table_path, exist_ok=True)

    if not DeltaTable.isDeltaTable(spark, table_path):
        # ── First load: create table from current batch ───────────────────────
        print(f"  [CREATE] Initialising Delta table at {table_path}")
        new_df.write.format("delta").mode("overwrite").save(table_path)
        return

    # ── Subsequent loads: merge ───────────────────────────────────────────────
    delta_table = DeltaTable.forPath(spark, table_path)

    join_condition = " AND ".join(
        f"target.{k} = source.{k}" for k in merge_keys
    )

    # All non-key columns get updated on match
    update_cols = {
        c: f"source.{c}"
        for c in new_df.columns
        if c not in merge_keys
    }

    print(f"  [MERGE]  Upserting into {table_path}  (keys: {merge_keys})")
    (
        delta_table.alias("target")
        .merge(new_df.alias("source"), join_condition)
        .whenMatchedUpdate(set=update_cols)
        .whenNotMatchedInsertAll()
        .execute()
    )

# ── Per-type processing ───────────────────────────────────────────────────────

def process_files(
    spark: SparkSession,
    files: list[str],
    file_type: str,
    schema,
    table_path: str,
    merge_keys: list[str],
) -> None:
    if not files:
        print(f"No {file_type} files found – skipping.")
        return

    combined_pd = []
    for fpath in files:
        print(f"Reading {file_type.upper()}: {fpath}")
        for sheet_name, sheet_df in read_excel_file(fpath):
            print(f"  sheet={sheet_name}  rows={len(sheet_df)}")
            sheet_df = add_audit_columns(sheet_df, fpath, sheet_name, file_type)
            combined_pd.append(sheet_df)

    # Combine all sheets / files into one Spark DataFrame
    all_pd  = pd.concat(combined_pd, ignore_index=True)

    # Coerce types to match the declared schema
    for field in schema:
        col = field.name
        if col not in all_pd.columns:
            continue
        if isinstance(field.dataType, IntegerType):
            all_pd[col] = pd.to_numeric(all_pd[col], errors="coerce").astype("Int64")
        elif isinstance(field.dataType, DoubleType):
            all_pd[col] = pd.to_numeric(all_pd[col], errors="coerce")
        else:
            all_pd[col] = all_pd[col].astype(str)

    spark_df = spark.createDataFrame(all_pd, schema=schema)
    spark_df.cache()

    print(f"\nTotal rows to load ({file_type}): {spark_df.count()}")
    merge_into_delta(spark, spark_df, table_path, merge_keys, schema)
    spark_df.unpersist()

# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    xls_files  = glob.glob(os.path.join(EXCEL_DIR, "*.xls"))
    xlsx_files = glob.glob(os.path.join(EXCEL_DIR, "*.xlsx"))

    print(f"\nFound {len(xls_files)} .xls file(s)  and  {len(xlsx_files)} .xlsx file(s)\n")

    # ── Load XLS → sales_delta ────────────────────────────────────────────────
    print("=" * 60)
    print("Processing XLS files → sales_delta")
    print("=" * 60)
    process_files(
        spark,
        xls_files,
        file_type="xls",
        schema=XLS_SCHEMA,
        table_path=XLS_TABLE_PATH,
        merge_keys=XLS_MERGE_KEY,
    )

    # ── Load XLSX → employees_delta ───────────────────────────────────────────
    print("\n" + "=" * 60)
    print("Processing XLSX files → employees_delta")
    print("=" * 60)
    process_files(
        spark,
        xlsx_files,
        file_type="xlsx",
        schema=XLSX_SCHEMA,
        table_path=XLSX_TABLE_PATH,
        merge_keys=XLSX_MERGE_KEY,
    )

    # ── Verify ────────────────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("Verification – row counts in Delta tables")
    print("=" * 60)
    for label, path in [("sales_delta", XLS_TABLE_PATH), ("employees_delta", XLSX_TABLE_PATH)]:
        if DeltaTable.isDeltaTable(spark, path):
            cnt = spark.read.format("delta").load(path).count()
            print(f"  {label}: {cnt} rows")

    spark.stop()
    print("\nDone.")


if __name__ == "__main__":
    main()
