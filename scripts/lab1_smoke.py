"""LAB 1: kiểm tra Spark local, DataFrame và tác vụ groupBy."""
import json
import platform
from common import ROOT, spark_session, ensure_dirs
from pyspark.sql import functions as F

ensure_dirs()
spark = spark_session('ADM-Lab1-Smoke')
try:
    df = spark.range(0, 10000).withColumn('group_id', (F.col('id') % 5))
    summary = [(int(r['group_id']), int(r['count'])) for r in df.groupBy('group_id').count().orderBy('group_id').collect()]
    result = {'spark_version': spark.version, 'python': platform.python_version(),
              'master': spark.sparkContext.master, 'rows': df.count(),
              'partitions': df.rdd.getNumPartitions(), 'groups': summary}
    outfile = ROOT / 'reports' / 'lab1_environment.json'
    outfile.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    print(json.dumps(result, indent=2, ensure_ascii=False))
    assert result['rows'] == 10000 and len(result['groups']) == 5
    assert all(c == 2000 for _, c in result['groups'])
finally:
    spark.stop()
