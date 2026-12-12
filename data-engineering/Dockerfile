FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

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
