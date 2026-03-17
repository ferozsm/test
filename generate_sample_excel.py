"""
Generate sample XLS and XLSX Excel files with multiple sheets for testing.

XLS  schema -> Sales data   (order_id, product, quantity, unit_price, order_date, region)
XLSX schema -> Employee data (employee_id, name, department, salary, hire_date, status)
"""

import os
import pandas as pd
import xlwt
from datetime import date, timedelta
import random

OUTPUT_DIR = "sample_excel_files"
os.makedirs(OUTPUT_DIR, exist_ok=True)

random.seed(42)

# ── helpers ──────────────────────────────────────────────────────────────────

def random_date(start: date, end: date) -> date:
    return start + timedelta(days=random.randint(0, (end - start).days))


# ── XLS schema: Sales data ───────────────────────────────────────────────────

REGIONS   = ["North", "South", "East", "West"]
PRODUCTS  = ["Widget-A", "Widget-B", "Gadget-X", "Gadget-Y", "Tool-Z"]

def make_sales_sheet(n: int = 20) -> pd.DataFrame:
    return pd.DataFrame({
        "order_id":   [f"ORD-{1000 + i}" for i in range(n)],
        "product":    [random.choice(PRODUCTS)  for _ in range(n)],
        "quantity":   [random.randint(1, 100)   for _ in range(n)],
        "unit_price": [round(random.uniform(5.0, 500.0), 2) for _ in range(n)],
        "order_date": [random_date(date(2024, 1, 1), date(2024, 12, 31)).isoformat() for _ in range(n)],
        "region":     [random.choice(REGIONS)   for _ in range(n)],
    })


# ── XLSX schema: Employee data ───────────────────────────────────────────────

DEPARTMENTS = ["Engineering", "HR", "Finance", "Marketing", "Operations"]
STATUSES    = ["Active", "On Leave", "Terminated"]
NAMES       = ["Alice Johnson", "Bob Smith", "Carol White", "David Lee",
               "Eve Martinez", "Frank Brown", "Grace Kim", "Henry Davis",
               "Isla Wilson", "Jack Taylor", "Karen Anderson", "Liam Thomas"]

def make_employee_sheet(n: int = 15) -> pd.DataFrame:
    return pd.DataFrame({
        "employee_id": [f"EMP-{200 + i}" for i in range(n)],
        "name":        [random.choice(NAMES)        for _ in range(n)],
        "department":  [random.choice(DEPARTMENTS)  for _ in range(n)],
        "salary":      [round(random.uniform(40000, 150000), 2) for _ in range(n)],
        "hire_date":   [random_date(date(2015, 1, 1), date(2024, 6, 30)).isoformat() for _ in range(n)],
        "status":      [random.choice(STATUSES)     for _ in range(n)],
    })


# ── Write XLS files via xlwt directly (pandas 2.x dropped xlwt support) ──────

def df_to_xls_sheet(ws, df: pd.DataFrame) -> None:
    """Write a DataFrame into an xlwt worksheet."""
    for col_idx, col_name in enumerate(df.columns):
        ws.write(0, col_idx, col_name)
    for row_idx, row in enumerate(df.itertuples(index=False), start=1):
        for col_idx, val in enumerate(row):
            ws.write(row_idx, col_idx, val)

for file_num in range(1, 3):
    path = os.path.join(OUTPUT_DIR, f"sales_data_{file_num}.xls")
    wb = xlwt.Workbook()
    df_to_xls_sheet(wb.add_sheet("Q1_Sales"), make_sales_sheet(20))
    df_to_xls_sheet(wb.add_sheet("Q2_Sales"), make_sales_sheet(18))
    wb.save(path)
    print(f"Created: {path}")

# ── Write XLSX files (two files: one single-sheet, one two-sheet) ─────────────

path = os.path.join(OUTPUT_DIR, "employees_2024.xlsx")
with pd.ExcelWriter(path, engine="openpyxl") as writer:
    make_employee_sheet(15).to_excel(writer, sheet_name="Full_Time", index=False)
    make_employee_sheet(8).to_excel(writer,  sheet_name="Contractors", index=False)
print(f"Created: {path}")

path = os.path.join(OUTPUT_DIR, "employees_2023.xlsx")
with pd.ExcelWriter(path, engine="openpyxl") as writer:
    make_employee_sheet(12).to_excel(writer, sheet_name="All_Employees", index=False)
print(f"Created: {path}")

print("\nSample files ready in:", OUTPUT_DIR)
