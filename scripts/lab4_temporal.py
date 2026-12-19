"""LAB 4: mô tả biến động theo năm/tháng (Chương 4: dữ liệu động)."""
import json
from pyspark.sql import functions as F
from common import ROOT, spark_session

spark=spark_session('ADM-Lab4-Temporal')
try:
    df=spark.read.parquet(str(ROOT/'lake'/'silver'))
    by_year=[r.asDict() for r in df.groupBy('yr').agg(F.round(F.avg('cnt'),2).alias('mean_cnt'),
                          F.count('*').alias('n')).orderBy('yr').collect()]
    by_month=[r.asDict() for r in df.groupBy('mnth').agg(F.round(F.avg('cnt'),2).alias('mean_cnt'))
               .orderBy('mnth').collect()]
    output={'by_year':by_year,'by_month':by_month,
            'caution':'Khác biệt theo năm/tháng không tự nó chứng minh concept drift.'}
    (ROOT/'reports'/'lab4_temporal.json').write_text(json.dumps(output,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(output,indent=2,ensure_ascii=False))
finally:
    spark.stop()
