from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import psycopg2
import pytz

CITIES = {
    "Mumbai": (19.07, 72.87),
    "Delhi": (28.61, 77.20),
    "Bangalore": (12.97, 77.59)
}

def extract():
    all_data = []

    for city, (lat, lon) in CITIES.items():
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
        response = requests.get(url)

        if response.status_code == 200:
            data = response.json()
            weather = data['current_weather']

            all_data.append({
                "city": city,
                "temperature": weather["temperature"],
                "windspeed": weather["windspeed"],
                "time": weather["time"]
            })

    return all_data


def transform(ti):
    data = ti.xcom_pull(task_ids='extract_task')
    ist = pytz.timezone('Asia/Kolkata')

    transformed = []
    for record in data:
        transformed.append({
            "city": record["city"],
            "temperature": record["temperature"],
            "windspeed": record["windspeed"],
            "time": record["time"],
            "run_time": str(datetime.now(ist))    # ← IST timezone
        })

    return transformed

def load(ti):
    data = ti.xcom_pull(task_ids='transform_task')

    conn = psycopg2.connect(
        host="host.docker.internal",
        database="postgres",
        user="postgres",
        password="postgres",
        port="5432"
    )

    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data_15min (
            city TEXT,
            time TEXT,
            temperature FLOAT,
            windspeed FLOAT,
            run_time TEXT,
            PRIMARY KEY (city, time)
        )
    """)

    for record in data:
        cursor.execute("""
            INSERT INTO weather_data_15min (city, time, temperature, windspeed, run_time)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (city, time) DO NOTHING;
        """, (
            record["city"],
            record["time"],
            record["temperature"],
            record["windspeed"],
            record["run_time"]
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print("Multi-city weather data inserted!")


with DAG(
    dag_id='weather_etl_15min',
    start_date=datetime(2024, 1, 1),
    schedule='*/15 * * * *',    # ← every 15 minutes
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load
    )

    extract_task >> transform_task >> load_task