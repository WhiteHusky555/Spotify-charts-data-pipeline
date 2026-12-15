# Собирает общий образ для Airflow и генератора Spotify.
# Устанавливает библиотеки для работы с Kafka и ClickHouse.
FROM apache/airflow:2.11.2
COPY requirements.txt /tmp/lab-requirements.txt
RUN python -m pip install --no-cache-dir --disable-pip-version-check \
        "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/lab-requirements.txt \
    && python -m pip check

# Готовит каталог, куда генератор сможет сохранить позицию чтения CSV.
RUN mkdir -p /opt/airflow/generator_state
