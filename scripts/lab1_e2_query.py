"""LAB 1 - E2: lượt thuê trung bình theo giờ trong ngày làm việc (filter -> groupBy/agg -> orderBy),
đối chiếu độc lập bằng Python thuần (module csv, không dùng Spark)."""
import csv
import json
from collections import defaultdict

from common import ROOT, spark_session, ensure_dirs
from pyspark.sql import functions as F

CSV = ROOT / "data/raw/hour.csv"


def pure_python() -> dict:
    total, n = defaultdict(int), defaultdict(int)
    with CSV.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["workingday"] == "1":
                total[int(row["hr"])] += int(row["cnt"])
                n[int(row["hr"])] += 1
    return {h: (total[h], n[h]) for h in sorted(n)}


ensure_dirs()
spark = spark_session("Lab1-E2-HourlyDemand")
try:
    df = spark.read.csv(str(CSV), header=True, inferSchema=True)
    query = (df.filter(F.col("workingday") == 1)
             .groupBy("hr")
             .agg(F.count("*").alias("so_gio"),
                  F.sum("cnt").alias("tong_luot"),
                  F.avg("cnt").alias("tb_luot"))
             .orderBy(F.desc("tb_luot")))
    rows = query.collect()
    query.show(8)
finally:
    spark.stop()

check = pure_python()
assert len(rows) == len(check) == 24
for r in rows:
    total, n = check[r["hr"]]
    assert (r["tong_luot"], r["so_gio"]) == (total, n) and abs(r["tb_luot"] - total / n) < 1e-9

print("Đối chiếu bằng Python thuần:")
for h in (rows[0]["hr"], rows[-1]["hr"]):
    total, n = check[h]
    print(f"  hr={h:2d}: {total} / {n} = {total / n:.4f}")
print("Khớp cả 24 giờ.")

result = [r.asDict() for r in sorted(rows, key=lambda r: r["hr"])]
out = ROOT / "reports/lab1/evidence/e2_hourly.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(result, indent=2), encoding="utf-8")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

fig, ax = plt.subplots(figsize=(8, 3))
peak = {7, 8, 17, 18}
ax.bar([r["hr"] for r in result], [r["tb_luot"] for r in result],
       color=["#c05621" if r["hr"] in peak else "#2b6cb0" for r in result])
ax.set_xticks(range(24))
ax.set_xlabel("Giờ trong ngày")
ax.set_ylabel("Lượt thuê trung bình (lượt/giờ)")
ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
path = ROOT / "reports/lab1/figures/e2_hourly.png"
path.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(path, dpi=200)
