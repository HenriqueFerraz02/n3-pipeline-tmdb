FROM python:3.11-slim-bookworm

# Java é necessário para o Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Baixa o MongoDB Spark Connector já no build (fica em cache na imagem)
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages','org.mongodb.spark:mongo-spark-connector_2.12:10.4.0').getOrCreate().stop()"

COPY . .
CMD ["python", "pipeline.py", "--fonte", "amostra"]
