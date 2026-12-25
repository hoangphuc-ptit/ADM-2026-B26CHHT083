"""LAB 1 - E1: so sánh local[1] và local[2] trên cùng workload.

Mỗi phép đo chạy trong một tiến trình (một JVM) riêng. Hai cấu hình được chạy xen kẽ
qua ROUNDS vòng để nhiễu của máy chia đều. Trong mỗi tiến trình, mỗi workload chạy một
lượt làm nóng (bỏ đi) rồi RUNS lượt được tính giờ.
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time

import psutil

from common import ROOT

ROUNDS, RUNS = 3, 5
SIZES = {"nho_10k": 10_000, "lon_50M": 50_000_000}
INPUT_PARTITIONS = 8
OUT = ROOT / "reports/lab1/evidence/e1_parallel.json"


def worker(cores: int) -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    # Giữ nguyên cấu hình của common.spark_session(), chỉ thay master.
    spark = (SparkSession.builder.appName(f"Lab1-E1-local{cores}")
             .master(f"local[{cores}]")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.default.parallelism", "2")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        result = {"master": spark.sparkContext.master, "sizes": {}}
        for label, n in SIZES.items():
            times = []
            for i in range(RUNS + 1):
                # Dựng DataFrame mới ở mỗi lượt: collect() lại trên cùng một DataFrame sẽ
                # dùng lại shuffle đã ghi ở lượt trước và chỉ còn đo vài chục mili giây.
                df = (spark.range(0, n, numPartitions=INPUT_PARTITIONS)
                      .withColumn("group_id", F.col("id") % 1000)
                      .withColumn("x", F.sqrt("id") * F.sin("id")))
                query = df.groupBy("group_id").agg(F.count("*").alias("n"), F.sum("x").alias("s"))
                t0 = time.perf_counter()
                rows = query.collect()
                if i:  # lượt 0 là làm nóng
                    times.append(time.perf_counter() - t0)
            assert len(rows) == 1000 and sum(r["n"] for r in rows) == n
            result["sizes"][label] = {"rows": n, "input_partitions": df.rdd.getNumPartitions(),
                                      "seconds": times}
        print("RESULT " + json.dumps(result))
    finally:
        spark.stop()


def main() -> None:
    samples = {c: {k: [] for k in SIZES} for c in (1, 2)}
    for rnd in range(1, ROUNDS + 1):
        for cores in ((1, 2) if rnd % 2 else (2, 1)):
            proc = subprocess.run([sys.executable, __file__, "--worker", str(cores)],
                                  capture_output=True, text=True, check=True)
            line = next(l for l in proc.stdout.splitlines() if l.startswith("RESULT "))
            res = json.loads(line[7:])
            for label, data in res["sizes"].items():
                samples[cores][label] += data["seconds"]
            print(f"vòng {rnd}  {res['master']}: " + "  ".join(
                f"{k}={statistics.median(v['seconds']):.3f}s" for k, v in res["sizes"].items()),
                flush=True)

    summary = {
        "machine": {"logical_cpus": os.cpu_count(),
                    "ram_gib": round(psutil.virtual_memory().total / 2**30, 1),
                    "os": platform.platform()},
        "config": {"rounds": ROUNDS, "runs_per_round": RUNS, "input_partitions": INPUT_PARTITIONS,
                   "shuffle_partitions": 4, "driver_memory": "2g"},
        "results": {},
    }
    print(f"\n{'workload':10}{'local[1] (s)':>14}{'local[2] (s)':>14}{'speedup':>10}")
    for label, n in SIZES.items():
        m1, m2 = (statistics.median(samples[c][label]) for c in (1, 2))
        summary["results"][label] = {
            "rows": n, "median_local1_s": m1, "median_local2_s": m2, "speedup": m1 / m2,
            "samples_local1": samples[1][label], "samples_local2": samples[2][label]}
        print(f"{label:10}{m1:14.3f}{m2:14.3f}{m1 / m2:10.2f}")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    plot(summary)


def plot(summary: dict) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(8, 3.2))
    titles = {"nho_10k": "10.000 dòng", "lon_50M": "50 triệu dòng"}
    for ax, (label, r) in zip(axes, summary["results"].items()):
        bars = ax.bar(["local[1]", "local[2]"], [r["median_local1_s"], r["median_local2_s"]],
                      color=["#8c8c8c", "#2b6cb0"], width=0.6)
        ax.bar_label(bars, fmt="%.3f s", padding=2)
        ax.set_title(f"{titles[label]} (speedup {r['speedup']:.2f}×)", fontsize=10)
        ax.set_ylabel("Thời gian median (giây)")
        ax.margins(y=0.18)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    path = ROOT / "reports/lab1/figures/e1_parallel.png"
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=200)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--worker", type=int)
    args = p.parse_args()
    worker(args.worker) if args.worker else main()
