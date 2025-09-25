from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional

class WeatherRecord(BaseModel):
    city: str
    date: datetime
    temp_max: Optional[float] = Field(None)
    temp_min: Optional[float] = Field(None)
    precipitation: Optional[float] = Field(None)