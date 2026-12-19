"""LAB 1 - Mở rộng E2: Truy vấn Spark tự thiết kế trên hour.csv và kiểm chứng độc lập.

Câu hỏi: Vào ngày làm việc (workingday == 1), tổng lượt thuê xe trung bình (avg_cnt),
nhỏ nhất (min_cnt), lớn nhất (max_cnt) và nhiệt độ trung bình (avg_temp) theo từng giờ
(hr = 0..23) là bao nhiêu? Giờ nào cao điểm và thấp điểm nhất?

Chạy trên Windows CMD tại thư mục gốc dự án:
    .venv\Scripts\python.exe scripts\lab1_ext_e2.py

Đầu ra:
    - reports/lab1/lab1_e2_hourly_workingday.json
    - reports/lab1/lab1_e2_hourly_workingday.csv
"""
import csv
import json
import sys

import pandas as pd
from pyspark.sql import functions as F

from common import ROOT, spark_session

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

DATA_PATH = ROOT / "data" / "raw" / "hour.csv"
OUT_DIR = ROOT / "reports" / "lab1"


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    spark = spark_session("ADM-Lab1-E2-Hourly-Workingday")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # 1. Truy vấn bằng Apache Spark (filter -> groupBy/agg -> orderBy)
        df = spark.read.csv(str(DATA_PATH), header=True, inferSchema=True)
        total_rows = df.count()

        spark_res = (
            df.filter(F.col("workingday") == 1)
            .groupBy("hr")
            .agg(
                F.count("*").alias("n_records"),
                F.sum("cnt").alias("sum_cnt"),
                F.avg("cnt").alias("avg_cnt_raw"),
                F.min("cnt").alias("min_cnt"),
                F.max("cnt").alias("max_cnt"),
                F.avg("temp").alias("avg_temp_raw"),
            )
            .orderBy(F.col("avg_cnt_raw").desc(), F.col("hr").asc())
        )

        rows_spark = spark_res.collect()
        spark_display = (
            spark_res
            .withColumn("avg_cnt", F.round("avg_cnt_raw", 4))
            .withColumn("avg_temp", F.round("avg_temp_raw", 4))
            .select("hr", "n_records", "sum_cnt", "avg_cnt", "min_cnt", "max_cnt", "avg_temp")
        )

        spark_records = [
            {
                "hr": int(r["hr"]),
                "n_records": int(r["n_records"]),
                "sum_cnt": int(r["sum_cnt"]),
                "avg_cnt_raw": float(r["avg_cnt_raw"]),
                "avg_cnt": round(float(r["avg_cnt_raw"]), 4),
                "min_cnt": int(r["min_cnt"]),
                "max_cnt": int(r["max_cnt"]),
                "avg_temp_raw": float(r["avg_temp_raw"]),
                "avg_temp": round(float(r["avg_temp_raw"]), 4),
            }
            for r in rows_spark
        ]

        workingday_rows = sum(r["n_records"] for r in spark_records)
        print("=== LAB 01 - E2: TRUY VAN SPARK (workingday == 1, sap xep avg_cnt giam dan) ===")
        print(f"Tong dong hour.csv: {total_rows:,} | So dong workingday == 1: {workingday_rows:,}")
        spark_display.show(24, truncate=False)
    finally:
        spark.stop()

    # 2. Kiểm chứng độc lập toàn bộ 24 giờ bằng pandas (không dùng Spark)
    pdf = pd.read_csv(DATA_PATH)
    pdf_w = pdf[pdf["workingday"] == 1]
    pd_grouped = (
        pdf_w.groupby("hr", as_index=False)
        .agg(
            n_records=("cnt", "count"),
            sum_cnt=("cnt", "sum"),
            avg_cnt_raw=("cnt", "mean"),
            min_cnt=("cnt", "min"),
            max_cnt=("cnt", "max"),
            avg_temp_raw=("temp", "mean"),
        )
    )
    pd_map = {int(r["hr"]): r for _, r in pd_grouped.iterrows()}

    max_diff_avg_cnt = 0.0
    max_diff_avg_temp = 0.0
    for rec in spark_records:
        p = pd_map[rec["hr"]]
        assert rec["n_records"] == int(p["n_records"]), f"Lệch n_records ở hr={rec['hr']}"
        assert rec["sum_cnt"] == int(p["sum_cnt"]), f"Lệch sum_cnt ở hr={rec['hr']}"
        assert rec["min_cnt"] == int(p["min_cnt"]), f"Lệch min_cnt ở hr={rec['hr']}"
        assert rec["max_cnt"] == int(p["max_cnt"]), f"Lệch max_cnt ở hr={rec['hr']}"
        d_cnt = abs(rec["avg_cnt_raw"] - float(p["avg_cnt_raw"]))
        d_tmp = abs(rec["avg_temp_raw"] - float(p["avg_temp_raw"]))
        max_diff_avg_cnt = max(max_diff_avg_cnt, d_cnt)
        max_diff_avg_temp = max(max_diff_avg_temp, d_tmp)
        assert d_cnt <= 1e-6, f"Lệch avg_cnt_raw ở hr={rec['hr']}: {d_cnt}"
        assert d_tmp <= 1e-6, f"Lệch avg_temp_raw ở hr={rec['hr']}: {d_tmp}"

    # 3. Kiểm chứng số học trực tiếp bằng csv.DictReader cho 3 mốc (top 2 cao điểm + thấp nhất)
    target_hours = [spark_records[0]["hr"], spark_records[1]["hr"], spark_records[-1]["hr"]]
    manual_stats = {h: {"n": 0, "sum_cnt": 0} for h in target_hours}
    with DATA_PATH.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            if int(row["workingday"]) == 1:
                h = int(row["hr"])
                if h in manual_stats:
                    manual_stats[h]["n"] += 1
                    manual_stats[h]["sum_cnt"] += int(row["cnt"])

    checks = []
    print("=== KIEM CHUNG DOC LAP (SPARK vs PANDAS vs CSV THU CONG) ===")
    for h in target_hours:
        sp = next(r for r in spark_records if r["hr"] == h)
        pd_r = pd_map[h]
        m = manual_stats[h]
        m_avg_raw = m["sum_cnt"] / m["n"]
        assert sp["sum_cnt"] == m["sum_cnt"] and sp["n_records"] == m["n"]
        assert abs(sp["avg_cnt_raw"] - m_avg_raw) <= 1e-6
        checks.append({
            "hr": h,
            "spark_n": sp["n_records"],
            "pandas_n": int(pd_r["n_records"]),
            "csv_sum_cnt": m["sum_cnt"],
            "csv_formula": f"{m['sum_cnt']} / {m['n']} = {m_avg_raw:.4f}",
            "spark_avg_cnt": sp["avg_cnt"],
            "pandas_avg_cnt": round(float(pd_r["avg_cnt_raw"]), 4),
            "raw_abs_diff": float(f"{abs(sp['avg_cnt_raw'] - float(pd_r['avg_cnt_raw'])):.10f}"),
        })
        print(
            f"  hr={h:02d}: Spark avg={sp['avg_cnt']:.4f} | Pandas avg={float(pd_r['avg_cnt_raw']):.4f} | "
            f"CSV thu cong={m['sum_cnt']}/{m['n']}={m_avg_raw:.4f} | KHOP"
        )

    print(
        f"Kiem chung toan bo 24/24 gio (Spark vs Pandas): KHOP "
        f"(max_diff avg_cnt={max_diff_avg_cnt:.2e}, avg_temp={max_diff_avg_temp:.2e})"
    )

    clean_rows = [
        {k: v for k, v in r.items() if not k.endswith("_raw")}
        for r in spark_records
    ]

    # Lưu JSON và CSV
    out_json = OUT_DIR / "lab1_e2_hourly_workingday.json"
    payload = {
        "question": "Thong ke cnt (avg/min/max/sum) va temp trung binh theo gio (hr=0..23) vao ngay lam viec (workingday == 1)",
        "data_path": "data/raw/hour.csv",
        "total_rows_csv": total_rows,
        "workingday_rows": workingday_rows,
        "n_hours": len(clean_rows),
        "peak_hour": clean_rows[0],
        "lowest_hour": clean_rows[-1],
        "verified_all_24_hours_pandas": True,
        "max_raw_diff_avg_cnt": float(f"{max_diff_avg_cnt:.10f}"),
        "max_raw_diff_avg_temp": float(f"{max_diff_avg_temp:.10f}"),
        "manual_csv_checks": checks,
        "rows_ordered_by_avg_cnt_desc": clean_rows,
    }
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    out_csv = OUT_DIR / "lab1_e2_hourly_workingday.csv"
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["hr", "n_records", "sum_cnt", "avg_cnt", "min_cnt", "max_cnt", "avg_temp"])
        for r in clean_rows:
            writer.writerow([r["hr"], r["n_records"], r["sum_cnt"], r["avg_cnt"], r["min_cnt"], r["max_cnt"], r["avg_temp"]])

    print(f"Da luu: {out_json}")
    print(f"Da luu: {out_csv}")


if __name__ == "__main__":
    main()
