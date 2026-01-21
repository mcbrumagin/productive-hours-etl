FROM apache/airflow:2.8.1-python3.11

USER root

# Install system dependencies for psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy DAGs and SQL
COPY dags/ /opt/airflow/dags/
COPY sql/ /opt/airflow/sql/
