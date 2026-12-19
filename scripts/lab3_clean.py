"""LAB 3: chèn lỗi có kiểm soát, định lượng và loại trừ lỗi, xuất Silver Parquet."""
import json
import math
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs

ensure_dirs()
bronze = ROOT / 'lake' / 'bronze'
if not bronze.exists():
    raise SystemExit('Chưa có Bronze. Chạy scripts/lab2_batch.py trước.')
spark = spark_session('ADM-Lab3-Clean')
try:
    base = spark.read.parquet(str(bronze))
    # Tạo lỗi THỰC HÀNH ở RAM: thiếu hum, temp ngoài [0,1], cnt âm, ID trùng.
    dirty = (base.withColumn('hum', F.when(F.col('instant') % 97 == 0, F.lit(None).cast('double')).otherwise(F.col('hum')))
            .withColumn('temp',F.when(F.col('instant') % 151 == 0,F.lit(9.9)).otherwise(F.col('temp')))
            .withColumn('cnt',F.when(F.col('instant') % 211 == 0,F.lit(-5)).otherwise(F.col('cnt'))))
    dirty = dirty.unionByName(dirty.filter(F.col('instant') % 149 == 0))
    dirty_rows = dirty.count()
    duplicate_n = dirty_rows - dirty.dropDuplicates(['instant']).count()
    missing_hum = dirty.filter(F.col('hum').isNull()).count()
    bad_temp = dirty.filter((F.col('temp') < 0) | (F.col('temp') > 1)).count()
    bad_count = dirty.filter(F.col('cnt') < 0).count()
    # Khử trùng và lỗi; hum bị thiếu điền giá trị quy tắc 0.5 (không ước lượng từ test).
    clean = (dirty.dropDuplicates(['instant'])
             .filter(F.col('cnt') >= 0)
             .filter((F.col('temp') >= 0) & (F.col('temp') <= 1))
             .withColumn('hum',F.when(F.col('hum').isNull(),F.lit(0.5)).otherwise(F.col('hum')))
             .filter((F.col('hum') >= 0) & (F.col('hum') <= 1))
             .withColumn('is_weekend',F.when(F.col('weekday').isin(0,6),1).otherwise(0))
             .withColumn('is_peak',F.when(F.col('hr').isin(7,8,17,18),1).otherwise(0))
             .withColumn('hr_sin',F.sin(F.col('hr')*F.lit(2*math.pi/24)))
             .withColumn('hr_cos',F.cos(F.col('hr')*F.lit(2*math.pi/24))))
    silver = ROOT / 'lake' / 'silver'
    (clean.repartition(2).write.mode('overwrite').partitionBy('yr').parquet(str(silver)))
    clean_count = spark.read.parquet(str(silver)).count()
    qa = {'bronze_rows':base.count(),'dirty_rows':dirty_rows,'duplicate_rows_injected':duplicate_n,
          'missing_hum_injected':missing_hum,'invalid_temp_injected':bad_temp,
          'negative_cnt_injected':bad_count,'silver_rows':clean_count,
          'policy':'deduplicate instant; drop cnt<0 or temp outside [0,1]; fill hum null=0.5'}
    (ROOT/'reports'/'lab3_quality.json').write_text(json.dumps(qa,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(qa,ensure_ascii=False,indent=2))
    assert clean_count>0 and clean_count<=base.count()
finally:
    spark.stop()
