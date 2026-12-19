"""LAB 4: 2 mô hình hồi quy trong Spark ML, tách train/test theo thời gian."""
import json
import math
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from common import ROOT, spark_session, ensure_dirs

ensure_dirs()
silver = ROOT/'lake'/'silver'
if not silver.exists():
    raise SystemExit('Chưa có Silver: chạy scripts/lab3_clean.py trước.')
spark = spark_session('ADM-Lab4-SparkML')
try:
    df = spark.read.parquet(str(silver)).withColumn('epoch',F.unix_timestamp('event_ts'))
    cutoff = df.approxQuantile('epoch',[0.8],0.001)[0]
    train = df.filter(F.col('epoch')<=cutoff)
    test = df.filter(F.col('epoch')>cutoff)
    # Không dùng casual và registered: cnt = casual + registered (target leakage).
    features = ['hr','weekday','mnth','season','holiday','workingday','weathersit',
                'temp','atemp','hum','windspeed','yr','is_weekend','is_peak','hr_sin','hr_cos']
    train = VectorAssembler(inputCols=features,outputCol='features',handleInvalid='skip').transform(train)
    test = VectorAssembler(inputCols=features,outputCol='features',handleInvalid='skip').transform(test)
    models = {
      'linear_regression': LinearRegression(featuresCol='features',labelCol='cnt',maxIter=40,regParam=.1),
      'random_forest': RandomForestRegressor(featuresCol='features',labelCol='cnt',numTrees=15,maxDepth=6,seed=42)}
    scores = {}
    for name, estimator in models.items():
        fitted = estimator.fit(train)
        preds = fitted.transform(test)
        scores[name] = {metric:float(RegressionEvaluator(labelCol='cnt',predictionCol='prediction',metricName=metric).evaluate(preds))
                        for metric in ['rmse','mae','r2']}
        fitted.write().overwrite().save(str(ROOT/'models'/name))
    train_mean = train.agg(F.avg('cnt')).first()[0]
    baseline = test.select(F.sqrt(F.avg((F.col('cnt')-F.lit(train_mean))**2)).alias('rmse'),
                           F.avg(F.abs(F.col('cnt')-F.lit(train_mean))).alias('mae')).first()
    report = {'n_train':train.count(),'n_test':test.count(),'epoch_split_cutoff':cutoff,
              'feature_columns':features,'excluded_leakage_columns':['casual','registered'],
              'baseline_train_mean':{'rmse':float(baseline['rmse']),'mae':float(baseline['mae'])},
              'models':scores}
    (ROOT/'reports'/'lab4_models.json').write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(report,indent=2,ensure_ascii=False))
finally:
    spark.stop()
