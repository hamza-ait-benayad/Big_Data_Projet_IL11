FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu AS spark-runtime

USER root
WORKDIR /opt/spark/work-dir
RUN curl -fsSL \
    https://archive.apache.org/dist/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz \
    -o /tmp/spark-3.5.10-bin-hadoop3.tgz \
    && echo "45b47b81e28e78ec9604f42615e9dd751f5bfad83cce7e5400d11409bd5425a86748e996496981284312c5f75697606c85c75bca7c7aa09a692b6d4594353e88  /tmp/spark-3.5.10-bin-hadoop3.tgz" \
    | sha512sum --check \
    && mkdir -p /tmp/spark-dist \
    && tar -xzf /tmp/spark-3.5.10-bin-hadoop3.tgz --strip-components=1 \
    -C /tmp/spark-dist \
    spark-3.5.10-bin-hadoop3/jars \
    spark-3.5.10-bin-hadoop3/python \
    && cp -a /tmp/spark-dist/jars/. /opt/spark/jars/ \
    && cp -a /tmp/spark-dist/python/. /opt/spark/python/ \
    && chown -R spark:spark /opt/spark/jars /opt/spark/python \
    && rm -rf /tmp/spark-3.5.10-bin-hadoop3.tgz /tmp/spark-dist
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
