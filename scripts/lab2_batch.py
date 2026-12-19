"""LAB 2: đọc CSV, kiểm tra chất lượng, ghi Bronze Parquet phân vùng; mở rộng giả lập."""
import json
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs

ensure_dirs()
source = ROOT / 'data' / 'raw' / 'hour.csv'
if not source.exists():
    raise SystemExit('Chưa có data/raw/hour.csv. Chạy: python scripts/generate_data.py')
spark = spark_session('ADM-Lab2-Batch')
try:
    df = (spark.read.option('header', True).option('inferSchema', True)
          .csv(str(source)))
    expected = {'instant','dteday','yr','mnth','hr','temp','hum','cnt'}
    if not expected.issubset(df.columns):
        raise ValueError('Thiếu cột bắt buộc: ' + str(expected - set(df.columns)))
    df = df.withColumn('event_ts', F.to_timestamp(
        F.concat(F.col('dteday').cast('string'), F.lit(' '), F.lpad(F.col('hr').cast('string'),2,'0'), F.lit(':00:00')),
        'yyyy-MM-dd HH:mm:ss'))
    rows = df.count()
    null_ts = df.filter(F.col('event_ts').isNull()).count()
    if null_ts:
        raise ValueError(f'{null_ts} thời điểm event_ts không hợp lệ')
    bronze = ROOT / 'lake' / 'bronze'
    (df.repartition(2).write.mode('overwrite').partitionBy('yr','mnth').parquet(str(bronze)))
    confirm = spark.read.parquet(str(bronze)).count()
    # Dữ liệu dưới đây chỉ NHÂN BẢN nhằm thử tốc độ xử lý; KHÔNG phải dữ liệu thực mới.
    scaled = (df.crossJoin(spark.range(0,10).toDF('replica'))
              .withColumn('synthetic_id', F.concat_ws('-', F.col('instant'), F.col('replica'))))
    scaled_rows = scaled.count()
    (scaled.repartition(4).write.mode('overwrite').parquet(str(ROOT / 'lake' / 'scale_demo')))
    output = {'source_rows': rows, 'bronze_rows': confirm, 'scale_demo_rows': scaled_rows,
              'source_columns': df.columns, 'bronze_partitions': ['yr','mnth'],
              'notice': 'scale_demo chỉ là bản nhân bản 10x để luyện Spark'}
    (ROOT / 'reports' / 'lab2_batch.json').write_text(json.dumps(output,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(output,indent=2,ensure_ascii=False))
finally:
    spark.stop()
