FROM apache/airflow:2.8.1-python3.11

USER root
RUN apt-get update && apt-get install -y postgresql-client && apt-get clean

USER airflow
RUN pip install --no-cache-dir pandas psycopg2-binary openpyxl
