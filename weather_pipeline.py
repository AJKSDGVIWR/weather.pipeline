import dlt
from datetime import datetime
from validation import WeatherRecord  # import schema

def run_weather_pipeline():
    @dlt.source
    def weather_source():

        @dlt.resource(
            write_disposition="merge",
            primary_key=["date", "city"]
        )
        def weather_data(cursor_date=dlt.sources.incremental(
                "date",
                initial_value=datetime.strptime("2025-09-14", "%Y-%m-%d")
            )):
            
            # Example: cities list
            cities = [
                {"name": "New York", "lat": 40.7128, "lon": -74.0060},
                {"name": "London", "lat": 51.5074, "lon": -0.1278}
            ]
            
            all_rows = []
            for city in cities:
                # Simulate API call (replace with real API)
                api_data = [
                    {"date": "2025-09-14", "temp_max": 25, "temp_min": 15, "precipitation": 0},
                    {"date": "2025-09-15", "temp_max": None, "temp_min": None, "precipitation": None},
                ]
                
                for row in api_data:
                    # Convert types safely
                    row["date"] = datetime.strptime(row["date"], "%Y-%m-%d")
                    row["temp_max"] = float(row["temp_max"]) if row["temp_max"] is not None else None
                    row["temp_min"] = float(row["temp_min"]) if row["temp_min"] is not None else None
                    row["precipitation"] = float(row["precipitation"]) if row["precipitation"] is not None else None
                    row["city"] = city["name"]
                    
                    # Validate with Pydantic
                    record = WeatherRecord(**row)
                    all_rows.append(record.dict())
            
            return all_rows

        return weather_data()

    # ---------------------------
    # Create and run DLT pipeline
    # ---------------------------
    pipeline = dlt.pipeline(
        pipeline_name="weather_pipeline",
        destination="postgres",
        dataset_name="weather_data"  
    )

    load_info = pipeline.run(weather_source())
    print(load_info)

# ---------------------------
# Run pipeline if executed directly
# ---------------------------
if __name__ == "__main__":
    run_weather_pipeline()