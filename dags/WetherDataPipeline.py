import airflow
from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime, timedelta
import requests
import json


LATITUDE = '51.5074'
LONGITUDE = '-0.1278'
POSTGRES_CONNECTION_ID = "ULTRON_PROGRES"
WETHER_API_CONNECTION_ID = "WEATHER_API_ID"

default_args = {"owner": "airflow","start_date": datetime.now() - timedelta(days=1)}

##DAG

with DAG(
    "WeatherDataPipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False
) as dag:

    
    @task
    def get_weather_data():

        # Get the connection object

        httpHook = HttpHook(http_conn_id=WETHER_API_CONNECTION_ID,method="GET")
        ## https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&current_weather=true
        api_endpoint = f"/v1/forecast?latitude={LONGITUDE}&longitude={LATITUDE}&current_weather=true"
        response = httpHook.run(api_endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to get weather info !! { response.status_code }")



    @task
    def transform_weather_data(weather_data):
        current_weather = weather_data["current_weather"]
        transformed_data = {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode']
        }
        return transformed_data


    @task()
    def load_weather_data(transformed_data):
        """Load transformed data into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONNECTION_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # Create table if it doesn't exist
        cursor.execute("""
                       CREATE TABLE IF NOT EXISTS weather_data
                       (
                           latitude
                           FLOAT,
                           longitude
                           FLOAT,
                           temperature
                           FLOAT,
                           windspeed
                           FLOAT,
                           winddirection
                           FLOAT,
                           weathercode
                           INT,
                           timestamp
                           TIMESTAMP
                           DEFAULT
                           CURRENT_TIMESTAMP
                       );
                       """)

        # Insert transformed data into the table
        cursor.execute("""
                       INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection,
                                                 weathercode)
                       VALUES (%s, %s, %s, %s, %s, %s)
                       """, (
                           transformed_data['latitude'],
                           transformed_data['longitude'],
                           transformed_data['temperature'],
                           transformed_data['windspeed'],
                           transformed_data['winddirection'],
                           transformed_data['weathercode']
                       ))

        conn.commit()
        cursor.close()

    ## DAG Worklow
    weather_data = get_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)







