"""LAB 1 - Mở rộng E1: So sánh hiệu năng Spark local[1] và local[2].

Chạy trên Windows CMD tại thư mục gốc dự án:
    .venv\Scripts\python.exe scripts\lab1_ext_e1.py

Đầu ra:
    - reports/lab1/lab1_e1_benchmark.json
    - reports/lab1/lab1_e1_benchmark.csv
"""
import argparse
import csv
import ctypes
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "reports" / "lab1"

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def get_system_memory_mb():
    """Đọc tổng RAM và RAM trống hiện tại của hệ thống (MB), không cần thư viện ngoài."""
    if platform.system() == "Windows":
        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        mem = MEMORYSTATUSEX()
        mem.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(mem)):
            return {
                "total_ram_mb": round(mem.ullTotalPhys / (1024 ** 2), 1),
                "avail_ram_mb": round(mem.ullAvailPhys / (1024 ** 2), 1),
                "memory_load_pct": int(mem.dwMemoryLoad),
            }
    return {"total_ram_mb": None, "avail_ram_mb": None, "memory_load_pct": None}


def run_worker(master: str, n_rows: int, repeats: int, shuffle_partitions: int):
    """Chạy 1 cấu hình master trong tiến trình riêng để JVM SparkContext tách biệt hoàn toàn."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    threads = int(master.split("[")[1].split("]")[0])
    mem_before = get_system_memory_mb()

    t_init = time.perf_counter()
    spark = (
        SparkSession.builder
        .appName(f"ADM-Lab1-E1-{master}")
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.default.parallelism", str(threads))
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    init_sec = round(time.perf_counter() - t_init, 4)

    try:
        def build_agg():
            df = (
                spark.range(0, n_rows)
                .withColumn("group_id", F.col("id") % 10)
                .withColumn("val", ((F.col("id") * 17) % 1000).cast("double") / 10.0)
                .filter(F.col("val") >= 20.0)
            )
            agg_df = (
                df.groupBy("group_id")
                .agg(
                    F.count("*").alias("n"),
                    F.avg("val").alias("avg_val"),
                    F.stddev("val").alias("std_val"),
                    F.sum("val").alias("sum_val"),
                )
                .orderBy("group_id")
            )
            return df, agg_df

        df_meta, agg_meta = build_agg()
        input_partitions = df_meta.rdd.getNumPartitions()
        default_parallelism = spark.sparkContext.defaultParallelism

        # 1 lượt khởi động (warm-up), không tính vào thống kê thời gian
        t_warm = time.perf_counter()
        _ = agg_meta.collect()
        warmup_sec = round(time.perf_counter() - t_warm, 4)

        # Chạy lặp đo thời gian
        run_times = []
        last_rows = None
        for _ in range(repeats):
            _, agg_df = build_agg()
            t0 = time.perf_counter()
            last_rows = agg_df.collect()
            run_times.append(round(time.perf_counter() - t0, 4))

        mem_after = get_system_memory_mb()
        summary_groups = [
            {
                "group_id": int(r["group_id"]),
                "n": int(r["n"]),
                "avg_val": round(float(r["avg_val"]), 4),
                "std_val": round(float(r["std_val"]), 4),
                "sum_val": round(float(r["sum_val"]), 2),
            }
            for r in last_rows
        ]
        total_filtered_rows = sum(g["n"] for g in summary_groups)

        payload = {
            "master": master,
            "threads": threads,
            "spark_version": spark.version,
            "python_version": platform.python_version(),
            "n_rows_input": n_rows,
            "n_rows_filtered": total_filtered_rows,
            "input_partitions": input_partitions,
            "shuffle_partitions": shuffle_partitions,
            "default_parallelism": default_parallelism,
            "session_init_sec": init_sec,
            "warmup_sec": warmup_sec,
            "run_times_sec": run_times,
            "min_sec": round(min(run_times), 4),
            "median_sec": round(statistics.median(run_times), 4),
            "mean_sec": round(statistics.mean(run_times), 4),
            "max_sec": round(max(run_times), 4),
            "mem_before": mem_before,
            "mem_after": mem_after,
            "groups": summary_groups,
        }
        print("E1_RESULT_JSON:" + json.dumps(payload, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Lab 01 E1: So sanh local[1] vs local[2]")
    parser.add_argument("--worker", type=str, default=None, help="Chạy nội bộ 1 master")
    parser.add_argument("--rows", type=int, default=5_000_000, help="Số dòng spark.range")
    parser.add_argument("--repeats", type=int, default=5, help="Số lần lặp đo sau 1 warm-up")
    parser.add_argument("--shuffle-partitions", type=int, default=4, help="spark.sql.shuffle.partitions")
    args = parser.parse_args()

    if args.worker:
        run_worker(args.worker, args.rows, args.repeats, args.shuffle_partitions)
        return

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    masters = ["local[1]", "local[2]"]
    results = []

    print("=== LAB 01 - E1: SO SANH local[1] vs local[2] ===")
    print(
        f"Workload: spark.range(0, {args.rows:,}) -> withColumn -> filter(val>=20) "
        f"-> groupBy(10) -> agg(count,avg,std,sum) -> orderBy -> collect"
    )
    print(f"Cau hinh: 1 warm-up + {args.repeats} lan do / cau hinh | shuffle.partitions={args.shuffle_partitions}")
    print(f"He thong: {platform.system()} {platform.release()} | CPU logical={os.cpu_count()} | {get_system_memory_mb()}\n")

    for m in masters:
        print(f">>> Dang chay cau hinh {m} ...", flush=True)
        proc = subprocess.run(
            [
                sys.executable, __file__,
                "--worker", m,
                "--rows", str(args.rows),
                "--repeats", str(args.repeats),
                "--shuffle-partitions", str(args.shuffle_partitions),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        if proc.returncode != 0:
            print(f"LOI khi chay {m} (exit={proc.returncode}):")
            print(proc.stdout)
            print(proc.stderr)
            sys.exit(proc.returncode)

        marker_line = None
        for line in proc.stdout.splitlines():
            if line.startswith("E1_RESULT_JSON:"):
                marker_line = line[len("E1_RESULT_JSON:"):].strip()
        if not marker_line:
            print(f"Khong tim thay ket qua JSON tu worker {m}. Output:")
            print(proc.stdout)
            print(proc.stderr)
            sys.exit(1)

        data = json.loads(marker_line)
        results.append(data)
        print(
            f"    Hoan tat {m}: init={data['session_init_sec']}s | warmup={data['warmup_sec']}s | "
            f"runs={data['run_times_sec']} | median={data['median_sec']}s | "
            f"in_part={data['input_partitions']} | shuffle_part={data['shuffle_partitions']} | "
            f"rows_out={data['n_rows_filtered']:,}",
            flush=True,
        )

    # Kiểm chứng kết quả hai cấu hình trùng khớp tuyệt đối
    r1, r2 = results[0], results[1]
    assert r1["n_rows_filtered"] == r2["n_rows_filtered"], "Lệch tổng số dòng sau lọc!"
    assert r1["groups"] == r2["groups"], "Lệch kết quả tổng hợp giữa local[1] và local[2]!"

    speedup = round(r1["median_sec"] / r2["median_sec"], 3) if r2["median_sec"] > 0 else None
    pct_change = round((1.0 - r2["median_sec"] / r1["median_sec"]) * 100.0, 2) if r1["median_sec"] > 0 else None

    summary = {
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "cpu_logical_cores": os.cpu_count(),
        "workload_rows_input": args.rows,
        "workload_rows_filtered": r1["n_rows_filtered"],
        "repeats_per_config": args.repeats,
        "warmup_runs_per_config": 1,
        "shuffle_partitions": args.shuffle_partitions,
        "results_match": True,
        "speedup_local1_over_local2": speedup,
        "median_time_reduction_pct": pct_change,
        "ram_note": "mem_before/mem_after la RAM trong cua toan he thong (MB), khong phai rieng heap JVM Spark.",
        "configs": results,
    }

    json_path = OUT_DIR / "lab1_e1_benchmark.json"
    json_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    csv_path = OUT_DIR / "lab1_e1_benchmark.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "master", "threads", "input_partitions", "shuffle_partitions", "default_parallelism",
            "session_init_sec", "warmup_sec", "run_times_sec",
            "min_sec", "median_sec", "mean_sec", "max_sec",
            "avail_ram_before_mb", "avail_ram_after_mb", "rows_filtered"
        ])
        for c in results:
            writer.writerow([
                c["master"], c["threads"], c["input_partitions"], c["shuffle_partitions"],
                c["default_parallelism"], c["session_init_sec"], c["warmup_sec"],
                ";".join(str(x) for x in c["run_times_sec"]),
                c["min_sec"], c["median_sec"], c["mean_sec"], c["max_sec"],
                c["mem_before"]["avail_ram_mb"], c["mem_after"]["avail_ram_mb"],
                c["n_rows_filtered"],
            ])

    print("\n=== BANG TONG HOP E1 ===")
    print(f"{'Master':<10} {'InPart':>6} {'ShufP':>6} {'Init(s)':>8} {'Warm(s)':>8} {'Min(s)':>8} {'Med(s)':>8} {'Mean(s)':>8} {'Max(s)':>8} {'AvailRAM(MB)':>16}")
    print("-" * 98)
    for c in results:
        ram_str = f"{c['mem_before']['avail_ram_mb']}->{c['mem_after']['avail_ram_mb']}"
        print(
            f"{c['master']:<10} {c['input_partitions']:>6} {c['shuffle_partitions']:>6} "
            f"{c['session_init_sec']:>8.4f} {c['warmup_sec']:>8.4f} "
            f"{c['min_sec']:>8.4f} {c['median_sec']:>8.4f} {c['mean_sec']:>8.4f} {c['max_sec']:>8.4f} "
            f"{ram_str:>16}"
        )
    print(f"\nKiem chung ket qua (local[1] == local[2]): KHOP ({r1['n_rows_filtered']:,} dong sau loc, 10 nhom)")
    print(f"Speedup (median local[1] / median local[2]): {speedup}x (giam {pct_change}% thoi gian)")
    print(f"Da luu: {json_path}")
    print(f"Da luu: {csv_path}")


if __name__ == "__main__":
    main()
