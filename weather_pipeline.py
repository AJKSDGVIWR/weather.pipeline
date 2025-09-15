import dlt
import requests
from datetime import datetime,timedelta

def run_weather_pipeline():
    @dlt.source
    def weather_source():

        @dlt.resource(
            write_disposition="merge",
            primary_key=["date", "city"]
        )
        def weather_data(cursor_date=dlt.sources.incremental("date", initial_value="2020-01-01")):
            cities = [
                {"name": "New York", "lat": 40.7128, "lon": -74.0060},
                {"name": "London", "lat": 51.5074, "lon": -0.1278},
                {"name": "Tokyo", "lat": 35.6895, "lon": 139.6917},
            ]

            start_date = cursor_date.last_value or "2020-01-01"
            end_date = datetime.now().date()- timedelta(days=1)

            for city in cities:
                url = (
                    f"https://archive-api.open-meteo.com/v1/archive?"
                    f"latitude={city['lat']}&longitude={city['lon']}"
                    f"&start_date={start_date}&end_date={end_date}"
                    f"&daily=temperature_2m_max,temperature_2m_min,precipitation_sum"
                    f"&timezone=auto"
                )
                
                response = requests.get(url).json()
                if "daily" not in response:
                    continue
                
                for i, date_val in enumerate(response["daily"]["time"]):
                    yield {
                        "city": city["name"],
                        "date": date_val,
                        "temp_max": response["daily"]["temperature_2m_max"][i],
                        "temp_min": response["daily"]["temperature_2m_min"][i],
                        "precipitation": response["daily"]["precipitation_sum"][i],
                    }

        return weather_data


    pipeline = dlt.pipeline(
        pipeline_name="multi_city_weather",
        destination="postgres",
        dataset_name="weather_data"
    )

    load_info = pipeline.run(weather_source())
    print(load_info)

    return load_info

if __name__ == "__main__":
    run_weather_pipeline()