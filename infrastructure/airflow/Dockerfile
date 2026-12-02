FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0

COPY requirements.txt /requirements.txt

# Repeating the image's Airflow pin prevents provider resolution from changing core Airflow.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements.txt
