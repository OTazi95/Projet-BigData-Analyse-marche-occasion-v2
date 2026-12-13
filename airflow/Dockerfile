FROM apache/airflow:2.9.0-python3.11
USER root
RUN apt-get update -o Acquire::Retries=5 -o Acquire::http::Timeout="120" && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PIP_DEFAULT_TIMEOUT=1000
ENV PIP_RETRIES=15
USER airflow

# Layer 1: lightweight Python libraries
RUN pip install --no-cache-dir --default-timeout=1000 --retries=15 \
    "numpy<2.0" \
    boto3 \
    langdetect \
    psycopg2-binary \
    pandas \
    mlflow-skinny==2.17.0 \
    kafka-python \
    requests \
    beautifulsoup4

# Layer 2: PySpark + Delta Lake for spark-submit
RUN pip install --no-cache-dir --default-timeout=1000 --retries=15 \
    pyspark==3.5.3 \
    delta-spark==3.2.0
