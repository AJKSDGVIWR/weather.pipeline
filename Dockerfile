# Use the official Airflow image
FROM apache/airflow:2.7.3-python3.10

# Switch to root to install system dependencies and create directories
USER root

# Create necessary directories
RUN mkdir -p /opt/airflow/dags \
    /opt/airflow/logs \
    /opt/airflow/plugins \
    /opt/airflow/pipelines \
    /opt/airflow/.dlt \
    && chown -R airflow:root /opt/airflow

# Switch to airflow user for Python package installation
USER airflow

# Set working directory
WORKDIR /opt/airflow

# Install DLT 1.15.0, requests, and pydantic
RUN pip install --no-cache-dir "dlt==1.15.0" requests pydantic