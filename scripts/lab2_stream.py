"""LAB 2: mô phỏng luồng file JSON vào Spark Structured Streaming local."""
import csv
import json
import shutil
import time
from pathlib import Path
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, StringType
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs

ensure_dirs()
source = ROOT / 'data' / 'raw' / 'hour.csv'
if not source.exists():
    raise SystemExit('Chạy scripts/generate_data.py trước')

inbox = ROOT / 'stream' / 'inbox'
outbox = ROOT / 'lake' / 'stream_bronze'
checkpoint = ROOT / 'stream' / 'checkpoint'
for path in [inbox,outbox,checkpoint]:
    if path.exists():
        shutil.rmtree(path)  # demo tái lập: XÓA trạng thái streaming CŨ
    path.mkdir(parents=True, exist_ok=True)

schema = StructType([
    StructField('event_id',LongType()), StructField('event_time',StringType()),
    StructField('hr',IntegerType()), StructField('temp',DoubleType()),
    StructField('hum',DoubleType()), StructField('cnt',IntegerType()),
    StructField('source',StringType())])

with source.open(newline='',encoding='utf-8') as fp:
    events = []
    for row in csv.DictReader(fp):
        events.append({'event_id': int(row['instant']),
                       'event_time': f"{row['dteday']} {int(row['hr']):02d}:00:00",
                       'hr': int(row['hr']), 'temp': float(row['temp']),
                       'hum': float(row['hum']), 'cnt': int(row['cnt']),
                       'source': 'local_file_replay'})
        if len(events) == 120:
            break

spark = spark_session('ADM-Lab2-Stream')
query = None
try:
    stream = (spark.readStream.schema(schema).option('maxFilesPerTrigger',1)
              .json(str(inbox))
              .withColumn('event_ts',F.to_timestamp('event_time','yyyy-MM-dd HH:mm:ss')))
    query = (stream.writeStream.format('parquet')
             .option('path',str(outbox))
             .option('checkpointLocation',str(checkpoint))
             .trigger(processingTime='2 seconds').start())
    for batch_id in range(4):
        target = inbox / f'batch_{batch_id:02d}.json'
        pending = ROOT / 'stream' / f'pending_{batch_id:02d}.tmp'
        with pending.open('w',encoding='utf-8') as fp:
            for e in events[batch_id*30:(batch_id+1)*30]:
                fp.write(json.dumps(e,ensure_ascii=False)+'\n')
        pending.replace(target)  # hoàn thành file trước khi luồng nhìn thấy
        print(f'Đã phát batch {batch_id+1}/4: {target.name}')
        time.sleep(2.5)
    query.processAllAvailable()
    rows = spark.read.parquet(str(outbox)).count()
    res = {'emitted_files':4,'expected_events':len(events),'received_events':rows,
           'engine':'Spark Structured Streaming file source'}
    (ROOT / 'reports' / 'lab2_stream.json').write_text(json.dumps(res,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(res,indent=2,ensure_ascii=False))
    if rows != len(events):
        raise AssertionError(f'Dự kiến {len(events)} bản ghi, nhận {rows}')
finally:
    if query is not None and query.isActive:
        query.stop()
    spark.stop()
