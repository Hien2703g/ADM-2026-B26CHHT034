"""Tạo bộ dữ liệu mô phỏng bike sharing hoàn toàn offline, có seed cố định."""
import argparse
import csv
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ['instant','dteday','season','yr','mnth','hr','holiday','weekday','workingday',
           'weathersit','temp','atemp','hum','windspeed','casual','registered','cnt']


def generate(force=False):
    path = ROOT / 'data' / 'raw' / 'hour.csv'
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not force:
        print(f'Dataset đã tồn tại: {path}; không ghi đè. Dùng --force để tạo lại.')
        return
    random.seed(2026)
    start = datetime(2011, 1, 1)
    end = datetime(2013, 1, 1)
    with path.open('w', newline='', encoding='utf-8') as out:
        wr = csv.writer(out)
        wr.writerow(COLUMNS)
        dt, instant = start, 1
        while dt < end:
            month, hr = dt.month, dt.hour
            season = 1 if month in (1,2,12) else 2 if month in (3,4,5) else 3 if month in (6,7,8) else 4
            weekday = (dt.weekday() + 1) % 7
            holiday = int(dt.day == 1 and month in (1,5,9))
            workingday = int(weekday not in (0,6) and not holiday)
            weathersit = random.choices([1,2,3], weights=[0.65,0.27,0.08])[0]
            temp = min(1., max(0., 0.50 + 0.30 * math.sin(2 * math.pi * (dt.timetuple().tm_yday-80)/365) + random.gauss(0,.06)))
            atemp = min(1., max(0., temp + random.gauss(0,.035)))
            hum = min(1., max(0., .60 + random.gauss(0,.15)))
            windspeed = min(1., max(0., .25 + random.gauss(0,.09)))
            commute = 95 if workingday and hr in (7,8,17,18) else 0
            leisure = 70 if not workingday and 10 <= hr <= 17 else 0
            daytime = 120 if 7 <= hr <= 20 else 30
            drift = 45 if dt.year == 2012 else 0
            expected = 10 + daytime + commute + leisure + drift + temp*75 - (weathersit-1)*22 - hum*30
            cnt = max(1, round(expected + random.gauss(0,22)))
            casual = max(0, min(cnt, round(cnt * (0.2 if workingday else .45))))
            registered = cnt - casual
            wr.writerow([instant,dt.strftime('%Y-%m-%d'),season,dt.year-2011,month,hr,holiday,
                         weekday,workingday,weathersit,round(temp,4),round(atemp,4),round(hum,4),
                         round(windspeed,4),casual,registered,cnt])
            dt += timedelta(hours=1)
            instant += 1
    print(f'Đã tạo {instant-1:,} bản ghi mô phỏng tại: {path}')
    print('LƯU Ý: Dữ liệu mô phỏng để học kỹ thuật, không phải quan sát Bike Sharing thật.')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--force', action='store_true')
    generate(p.parse_args().force)
