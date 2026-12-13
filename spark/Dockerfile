FROM apache/spark:3.5.3-python3
USER root

ENV SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"
ENV PIP_DEFAULT_TIMEOUT=1000
ENV PIP_RETRIES=15

# Layer 1: lightweight core & numpy/pandas (cached independently)
RUN pip install --no-cache-dir --default-timeout=1000 --retries=15 --no-deps delta-spark==3.2.0 && \
    pip install --no-cache-dir --default-timeout=1000 --retries=15 \
        "numpy<2.0" \
        pandas \
        psycopg2-binary

# Layer 2: MLflow client, S3/MinIO, Kafka & HTTP clients
RUN pip install --no-cache-dir --default-timeout=1000 --retries=15 \
        importlib-metadata \
        mlflow-skinny==2.17.0 \
        boto3 \
        langdetect \
        kafka-python \
        requests

# Create working and Ivy cache directories writable by Spark user (UID 185)
RUN mkdir -p /opt/spark-jobs /opt/quality /opt/governance /opt/data /tmp/.ivy2 && \
    chown -R 185:0 /opt/spark-jobs /opt/quality /opt/governance /opt/data /tmp/.ivy2 && \
    chmod -R 775 /tmp/.ivy2

# Default spark-defaults.conf location for Apache Spark official image
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER 185
WORKDIR /opt/spark-jobs
