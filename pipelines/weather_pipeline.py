import requests
import dlt
from pydantic import BaseModel
from datetime import datetime, timedelta
from typing import Any, Iterable

def run_weather_pipeline():
    # -----------------------------
    # 1. Define the record schema
    # -----------------------------
    class WeatherRecord(BaseModel):
        city: str
        date: datetime
        temp_max: float = 0.0
        temp_min: float = 0.0
        precipitation: float = 0.0
        wind_max: float = 0.0      # Max wind speed
        wind_mean: float = 0.0     # Mean wind speed

    # -----------------------------
    # 2. Define DLT source
    # -----------------------------
    @dlt.source  # type: ignore
    def weather_source():
        @dlt.resource(  # type: ignore 
            write_disposition="merge",
            primary_key=["date", "city"],
            table_name="weather_data"
        )
        def weather_data() -> Iterable[Any]:  
            cities = [
                {"name": "Hyderabad", "lat": 17.3850, "lon": 78.4867},
                {"name": "Nellore", "lat": 14.4426, "lon": 79.9865},
                {"name": "Chennai", "lat": 13.0827, "lon": 80.2707},
                {"name": "Banglore", "lat": 12.9716, "lon": 77.5946},
                {"name": "Kochi", "lat": 9.9312, "lon": 76.2673},
                {"name": "Mumbai", "lat": 19.0760, "lon": 79.9865},
                {"name": "Goa", "lat": 15.2993, "lon": 74.1240}
            ]

            start_date = (datetime.now().date() - timedelta(days=180)).strftime("%Y-%m-%d")
            end_date = (datetime.now().date() - timedelta(days=1)).strftime("%Y-%m-%d")

            for city in cities:
                url = (
                    f"https://archive-api.open-meteo.com/v1/archive?"
                    f"latitude={city['lat']}&longitude={city['lon']}"
                    f"&start_date={start_date}&end_date={end_date}"
                    f"&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,"
                    f"windspeed_10m_max,windspeed_10m_mean"
                    f"&timezone=auto"
                )
                response = requests.get(url, timeout=30).json()

                if "daily" not in response or not response["daily"].get("time"):
                    print(f"[WARNING] No daily data for {city['name']}")
                    continue

                for i, date_val in enumerate(response["daily"]["time"]):
                    row_data = {
                        "city": city["name"],
                        "date": datetime.strptime(date_val, "%Y-%m-%d"),
                        "temp_max": response["daily"]["temperature_2m_max"][i] or 0.0,
                        "temp_min": response["daily"]["temperature_2m_min"][i] or 0.0,
                        "precipitation": response["daily"]["precipitation_sum"][i] or 0.0,
                        "wind_max": response["daily"]["windspeed_10m_max"][i] or 0.0,
                        "wind_mean": response["daily"]["windspeed_10m_mean"][i] or 0.0,
                    }
                    yield WeatherRecord(**row_data).dict()

        return weather_data

    # -----------------------------
    # 3. Create and run pipeline
    # -----------------------------
    pipeline = dlt.pipeline(
        pipeline_name="weather_dlt_postgres",
        destination="postgres",
        dataset_name="weather_data",
    )

    load_info = pipeline.run(weather_source())
    print(load_info)