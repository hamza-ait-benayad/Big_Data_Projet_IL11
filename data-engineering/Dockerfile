FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
WORKDIR /opt/spark/work-dir
COPY --chown=spark:spark conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY --chown=spark:spark src/ ./src/

USER spark
