"""Cấu hình Spark local chung cho bốn bài thực hành ADM."""
from pathlib import Path
import os
import sys
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]


def spark_session(name: str) -> SparkSession:
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    return (SparkSession.builder.appName(name)
            .master('local[2]')
            .config('spark.sql.shuffle.partitions', '4')
            .config('spark.default.parallelism', '2')
            .config('spark.driver.memory', '2g')
            .config('spark.sql.session.timeZone', 'UTC')
            .getOrCreate())


def ensure_dirs():
    for d in ('data/raw', 'lake', 'reports', 'models'):
        (ROOT / d).mkdir(parents=True, exist_ok=True)
