"""LAB 1 (kiểm thử cá nhân): kiểm tra tính nhất quán của hour.csv trước khi dùng cho Lab 2-4."""
import json

from common import ROOT, spark_session, ensure_dirs
from pyspark.sql import functions as F

ensure_dirs()
spark = spark_session("Lab1-DataChecks")
try:
    df = spark.read.csv(str(ROOT / "data/raw/hour.csv"), header=True, inferSchema=True)
    rows = df.count()
    result = {
        "rows": rows,
        "columns": len(df.columns),
        "null_cells": sum(df.filter(F.col(c).isNull()).count() for c in df.columns),
        "duplicate_instant": rows - df.select("instant").distinct().count(),
        "duplicate_date_hour": rows - df.select("dteday", "hr").distinct().count(),
        "cnt_not_equal_casual_plus_registered":
            df.filter(F.col("cnt") != F.col("casual") + F.col("registered")).count(),
        "hr_outside_0_23": df.filter(~F.col("hr").between(0, 23)).count(),
        "normalized_outside_0_1": df.filter(
            ~(F.col("temp").between(0, 1) & F.col("atemp").between(0, 1)
              & F.col("hum").between(0, 1) & F.col("windspeed").between(0, 1))).count(),
        "corr_with_cnt": {c: round(df.stat.corr(c, "cnt"), 4)
                          for c in ("casual", "registered", "temp", "hum", "windspeed", "hr")},
    }
    out = ROOT / "reports/lab1/evidence/lab1_checks.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
finally:
    spark.stop()
