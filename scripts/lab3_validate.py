"""LAB 3: kiểm tra tự động sau làm sạch; đầu ra pass/fail rõ ràng."""
import json
from pyspark.sql import functions as F
from common import ROOT, spark_session

spark=spark_session('ADM-Lab3-Validate')
try:
    df=spark.read.parquet(str(ROOT/'lake'/'silver'))
    checks={
      'rows':df.count(),
      'duplicate_instant':df.count()-df.dropDuplicates(['instant']).count(),
      'null_hum':df.filter(F.col('hum').isNull()).count(),
      'bad_temp':df.filter((F.col('temp')<0)|(F.col('temp')>1)).count(),
      'bad_cnt':df.filter(F.col('cnt')<0).count(),
      'null_event_ts':df.filter(F.col('event_ts').isNull()).count()
    }
    checks['passed']=(checks['rows']>0 and all(v==0 for k,v in checks.items() if k not in ('rows','passed')))
    (ROOT/'reports'/'lab3_validation.json').write_text(json.dumps(checks,indent=2),encoding='utf-8')
    print(json.dumps(checks,indent=2))
    if not checks['passed']:
        raise AssertionError('Silver chưa đạt tiêu chí chất lượng')
finally:
    spark.stop()
