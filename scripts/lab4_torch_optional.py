"""TÙY CHỌN: deep learning PyTorch CPU (2 hidden layers), không yêu cầu GPU/cluster."""
import json
import random
import numpy as np
from common import ROOT, spark_session
from pyspark.sql import functions as F
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
try:
    import torch
    from torch import nn
except ImportError as exc:
    raise SystemExit('PyTorch chưa cài. Tùy chọn: python -m pip install torch --index-url https://download.pytorch.org/whl/cpu') from exc

random.seed(42)
np.random.seed(42)
torch.manual_seed(42)
torch.set_num_threads(2)
ref=json.loads((ROOT/'reports'/'lab4_models.json').read_text(encoding='utf-8'))
features=ref['feature_columns']
spark=spark_session('ADM-PyTorch-Optional')
try:
    df=spark.read.parquet(str(ROOT/'lake'/'silver')).withColumn('epoch',F.unix_timestamp('event_ts'))
    train=df.filter(F.col('epoch')<=ref['epoch_split_cutoff']).select(*features,'cnt').toPandas()
    test=df.filter(F.col('epoch')>ref['epoch_split_cutoff']).select(*features,'cnt').toPandas()
finally:
    spark.stop()

xscale=StandardScaler()
yscale=StandardScaler()
xtrain=xscale.fit_transform(train[features].to_numpy(dtype=np.float32)).astype(np.float32)
xtest=xscale.transform(test[features].to_numpy(dtype=np.float32)).astype(np.float32)
ytrain=yscale.fit_transform(train[['cnt']].to_numpy(dtype=np.float32)).astype(np.float32)

X=torch.from_numpy(xtrain)
y=torch.from_numpy(ytrain)
model=nn.Sequential(nn.Linear(len(features),32),nn.ReLU(),nn.Linear(32,16),nn.ReLU(),nn.Linear(16,1))
optimizer=torch.optim.Adam(model.parameters(),lr=0.003)
loss_fn=nn.MSELoss()
for epoch in range(100):
    model.train()
    optimizer.zero_grad()
    loss=loss_fn(model(X),y)
    loss.backward()
    optimizer.step()
    if epoch in (0,24,49,74,99):
        print(f'epoch={epoch+1:3d}, train_scaled_mse={loss.item():.6f}')
model.eval()
with torch.no_grad():
    prediction_scaled=model(torch.from_numpy(xtest)).numpy()
pred=yscale.inverse_transform(prediction_scaled).ravel()
report={'engine':'PyTorch CPU, 2 hidden layers, 100 epochs, illustrative only',
        'rmse':float(mean_squared_error(test['cnt'],pred)**0.5),
        'mae':float(mean_absolute_error(test['cnt'],pred)),
        'r2':float(r2_score(test['cnt'],pred)),
        'note':'Không có hyperparameter search và early stopping; chỉ dùng làm ví dụ CPU.'}
(ROOT/'reports'/'lab4_torch_optional.json').write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
print(json.dumps(report,indent=2,ensure_ascii=False))
