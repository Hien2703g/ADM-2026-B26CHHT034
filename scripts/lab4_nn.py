"""LAB 4: minh họa mạng nơ-ron đa tầng (2 hidden layers) trên CPU local, không phân tán."""
import json
import warnings
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.compose import TransformedTargetRegressor
from sklearn.neural_network import MLPRegressor
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
from common import ROOT, spark_session
from pyspark.sql import functions as F

metrics_path = ROOT/'reports'/'lab4_models.json'
if not metrics_path.exists():
    raise SystemExit('Chạy scripts/lab4_models.py trước.')
ref = json.loads(metrics_path.read_text(encoding='utf-8'))
spark = spark_session('ADM-Lab4-ANN-CPU')
try:
    df = spark.read.parquet(str(ROOT/'lake'/'silver')).withColumn('epoch',F.unix_timestamp('event_ts'))
    features = ref['feature_columns']
    train = df.filter(F.col('epoch')<=ref['epoch_split_cutoff']).select(*features,'cnt').toPandas()
    test = df.filter(F.col('epoch')>ref['epoch_split_cutoff']).select(*features,'cnt').toPandas()
finally:
    spark.stop()

reg = TransformedTargetRegressor(
    regressor=make_pipeline(StandardScaler(), MLPRegressor(hidden_layer_sizes=(24,12),
                                max_iter=180,early_stopping=True,random_state=42,
                                learning_rate_init=.003,n_iter_no_change=12)),
    transformer=StandardScaler())
with warnings.catch_warnings():
    warnings.simplefilter('ignore',category=UserWarning)
    reg.fit(train[features],train['cnt'])
y_pred=reg.predict(test[features])
report={'algorithm':'CPU multilayer perceptron, hidden=(24,12), scikit-learn; NOT distributed Deep Learning',
        'rmse':float(mean_squared_error(test['cnt'],y_pred)**.5),
        'mae':float(mean_absolute_error(test['cnt'],y_pred)),
        'r2':float(r2_score(test['cnt'],y_pred)),
        'n_train':len(train),'n_test':len(test)}
(ROOT/'reports'/'lab4_nn.json').write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
print(json.dumps(report,indent=2,ensure_ascii=False))
