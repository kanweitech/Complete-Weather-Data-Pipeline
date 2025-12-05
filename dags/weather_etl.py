from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2
import os
import logging

# Retrieve API key from environment variable (set via Docker Compose)
API_KEY = os.getenv("OPENWEATHER_API_KEY")

# List of major Austria cities with coordinates for accurate weather data
CITIES = [
    {"name": "Vienna", "lat": 48.2083, "lon": 16.3725},
    {"name": "Graz", "lat": 47.0708, "lon": 15.4386},
    {"name": "Linz", "lat": 48.3058, "lon": 14.2864},
    {"name": "Lochau", "lat": 47.5167, "lon": 9.7500},
    {"name": "Salzburg", "lat": 47.8000, "lon": 13.0450},
    {"name": "Innsbruck", "lat": 47.2683, "lon": 11.3933},
    {"name": "Klagenfurt", "lat": 46.6167, "lon": 14.3000},
    {"name": "Villach", "lat": 46.6167, "lon": 13.8500},
    {"name": "Wels", "lat": 48.1500, "lon": 14.0167},
    {"name": "Sankt Pölten", "lat": 48.2000, "lon": 15.6167}
]

# Functions to fetch current weather data from OPenWeatherMap API
def fetch_weather(lat, lon, city_name):
    try:
        url = f"https://api.openweathermap.org/data/3.0/onecall?lat={lat}&lon={lon}&exclude={part}&appid={API_key}&units=metric"
        response = requests.get(url)
        data = response.json()
        weather = {
            "city": city_name,
            "temperature": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "description": data["main"]["weather"][0]["description"],
            "date": datetime.utcnow().date()
        }
        return weather
    except Exception as e:
        print(f"An error occurred: {e}")

# Function to connect to PostgreSQL and store weather data
def store_weather():
    print("Tasking running")
    # Connect to PostgreSQL container (host is servive name in Docker Compose)
    conn = psycopg2.connect(
        host="postgres",
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )
    cur = conn.cursor()

    for city in CITIES:
        try: 
            # Fetch and log weather data
            weather = fetch_weather(city["lat"], city["lon"], city["name"])
            logging.info(f"Fetched weather for {city['name']}: {weather}")

            # Insert weather data into weather table
            insert_query = """ 
            INSERT INTO weather (city, temperature, humidity, weather_description, date) 
            VALUES (%s, %s, %s, %s, %s)
            """
            cur.execute(insert_query, (
                weather["city"],
                weather["temperature"],
                weather["humidity"],
                weather["description"],
                weather["date"]
            ))

            logging.info(f"Inserted weather data for {city['name']} into database successfully!.")
        except Exception as e:
            logging.error(f"Error processing city {city['name']}: {e}")
    
    conn.commit()
    cur.close()
    conn.close()

# Define Airflow DAG
default_args = {
    "start_date": datetime(2025, 11, 24),
}

# DAG definition: runs daily and triggers weather fetch/store task
with DAG (
    dag_id="weather_etl",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    description="Weather ETL pipeline",

) as dag:
    store_weather_task = PythonOperator(
        task_id="store_weather",
        python_callable=store_weather
    )

    store_weather_task
