ARG AIRFLOW_IMAGE_NAME=apache/airflow:3.3.2-python3.12
FROM ${AIRFLOW_IMAGE_NAME}

# Python deps your DAGs need. Add to requirements.txt, then:
#   docker compose build && docker compose up -d
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
