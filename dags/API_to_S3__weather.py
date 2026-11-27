import requests
from airflow import DAG
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator
from airflow.providers.telegram.operators.telegram import TelegramOperator
from datetime import datetime
from datetime import timedelta
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.models.param import Param



def fetch_weather():
    import pandas as pd


    
    context = get_current_context()
    ds = context["ds"]
    
    start_date = context["params"]["start_date"] or ds
    end_date = context["params"]["end_date"] or start_date

    print(context)


    url = Variable.get("weather_api_url")
    response = requests.get(
        url, params={
            "latitude": 55.752,
            "longitude": 37.6178,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": ["temperature_2m", "rain"],
        }, timeout=20,
    )
    response.raise_for_status()
    hourly = response.json()["hourly"]
    df = pd.DataFrame({
        "time": hourly["time"],
        "temperature": hourly["temperature_2m"],
        "rain": hourly["rain"],
    })
    print(df.head())



    S3Hook(aws_conn_id="lesson_s3").load_string(
        string_data=df.to_json(orient="records"),
        key=f"weather/moscow_{start_date}_{end_date}.json",
        bucket_name=Variable.get("weather_bucket"),
        replace=True,
    )


    return {"start_date": start_date, "end_date": end_date, "total_rows": len(df)}


dag = DAG(
    dag_id="API_to_S3__weather",
    start_date=datetime(2026, 11, 10),
    schedule="0 6 * * *",
    catchup=True,
    max_active_runs=1,
    params={
    "start_date": Param(
        "",
        type="string",
        pattern=r"^$|^\d{4}-\d{2}-\d{2}$",
        description=(
            "Начальная дата ретро-загрузки в формате YYYY-MM-DD. "
            "Пусто = ds."
        ),
    ),
    "end_date": Param(
        "",
        type="string",
        pattern=r"^$|^\d{4}-\d{2}-\d{2}$",
        description=(
            "Конечная дата ретро-загрузки в формате YYYY-MM-DD. "
            "Пусто = start_date."
            ),
        ),
    },
    description="PythonOperator, XCom, Connection and Variable",
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lesson", "weather"],
)

api_to_s3 = PythonOperator(
    task_id="api_to_s3",
    python_callable=fetch_weather,
    dag=dag,
)

notify_telegram = TelegramOperator(
    task_id="notify_telegram",
    telegram_conn_id="lesson_telegram",
    text=(
        "Загружено "
        "{{ ti.xcom_pull('api_to_s3')['total_rows'] }} строк "
        "за период "
        "{{ ti.xcom_pull('api_to_s3')['start_date'] }} — "
        "{{ ti.xcom_pull('api_to_s3')['end_date'] }}"
    ),
    dag=dag,
)


api_to_s3 >> notify_telegram




