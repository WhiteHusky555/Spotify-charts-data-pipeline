FROM apache/airflow:2.11.2
COPY requirements.txt /tmp/lab-requirements.txt
RUN python -m pip install --no-cache-dir --disable-pip-version-check \
        "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/lab-requirements.txt \
    && python -m pip check
