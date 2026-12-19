"""LAB 2: câu truy vấn kiểm tra dữ liệu Bronze, DataFrame API và Spark SQL."""
from pyspark.sql import functions as F
from common import ROOT, spark_session

spark = spark_session('ADM-Lab2-SQL')
try:
    df = spark.read.parquet(str(ROOT/'lake'/'bronze'))
    df.createOrReplaceTempView('bike_bronze')
    print('Spark SQL: số lượt thuê trung bình theo năm và tháng')
    spark.sql('SELECT yr, mnth, COUNT(*) AS n, ROUND(AVG(cnt),2) AS avg_cnt '
              'FROM bike_bronze GROUP BY yr,mnth ORDER BY yr,mnth').show(24,truncate=False)
    print('Ví dụ lọc có thể tận dụng partition pruning')
    df.filter((F.col('yr')==0) & (F.col('mnth')==1)).explain()
finally:
    spark.stop()
