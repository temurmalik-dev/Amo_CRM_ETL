import json
import time
import pandas as pd
import requests
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

with open('auth.json', encoding='utf-8') as f:
    data = json.load(f)

BASE_URL = f"https://{data['subdomain']}.amocrm.ru"


def get_header():
    return {
        'Authorization': f"Bearer {data['token']}"
    }


def get_data(url, key):
    rows = []
    page = 1
    while True:
        for attempt in range(1, 6):
            try:
                response = requests.get(
                    url,
                    headers=get_header(),
                    params={'limit': 250, 'page': page},
                    timeout=60
                )
                break
            except requests.exceptions.ConnectionError:
                print(f'{page}-sahifa: ulanish uzildi, qayta urinish {attempt}/5')
                time.sleep(2)
        else:
            raise RuntimeError(f'{page}-sahifani 5 marta urinib ham olib bo\'lmadi')

        time.sleep(0.3)
        if response.status_code == 204:   # ma'lumot tugadi
            break
        raw = response.json()
        rows += raw['_embedded'][key]
        page += 1

    df = pd.json_normalize(rows)

    return df

def to_dt(s):
    return (pd.to_datetime(s, unit='s', utc=True)
              .dt.tz_convert('Asia/Tashkent')
              .dt.tz_localize(None))


db_url = URL.create(
    drivername="postgresql+psycopg2",
    username=data['db_user'],
    password=data['db_password'],
    host="host.docker.internal",
    port=data['db_port'],
    database=data['db_name'],
)

engine = create_engine(db_url)


def load_data(df, table_name):
    df = df.copy()
    df.columns = [c.replace('.', '_').lstrip('_') for c in df.columns]
    df.to_sql(table_name, engine, if_exists='replace', index=False)
    print(f'{table_name}: {len(df)} qator yuklandi')