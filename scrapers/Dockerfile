FROM python:3.11-slim
ENV PIP_DEFAULT_TIMEOUT=1000
ENV PIP_RETRIES=15
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=1000 --retries=15 -r requirements.txt
# Data directory for Kaggle dataset
RUN mkdir -p /opt/data
COPY . .
# Default: keep alive for Airflow/CLI to exec into
CMD ["tail", "-f", "/dev/null"]
