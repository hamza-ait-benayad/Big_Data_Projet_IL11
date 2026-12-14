FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu AS spark-runtime

USER root
WORKDIR /opt/spark/work-dir
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/event-venv \
    && /opt/event-venv/bin/pip install --no-cache-dir 'jsonschema[format-nongpl]>=4.23,<5'
RUN /opt/event-venv/bin/pip install --no-cache-dir numpy==1.26.4 \
    && install -d -o spark -g spark /opt/spark/analytics-ivy
ENV PYSPARK_PYTHON=/opt/event-venv/bin/python
COPY --chown=spark:spark conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY --chown=spark:spark src/ ./src/

USER spark

FROM spark-runtime AS airflow
USER root
ARG AIRFLOW_VERSION=3.1.8
RUN python3 -m venv /opt/airflow-venv \
    && /opt/airflow-venv/bin/pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" boto3 psycopg2-binary \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt" \
    && install -d -o spark -g spark /opt/airflow
ENV AIRFLOW_HOME=/opt/airflow
ENV PATH="/opt/airflow-venv/bin:${PATH}"
COPY --chown=spark:spark orchestration/ /opt/il11-airflow/dags/
USER spark
CMD ["/opt/airflow-venv/bin/airflow", "standalone"]

FROM spark-runtime AS runtime
