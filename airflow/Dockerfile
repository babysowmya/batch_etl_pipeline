FROM apache/airflow:2.8.1
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
        curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV SPARK_VERSION=3.5.3
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

COPY spark-3.5.3-bin-hadoop3.tgz /tmp/spark.tgz
RUN mkdir -p ${SPARK_HOME} && \
    tar -xzf /tmp/spark.tgz -C ${SPARK_HOME} --strip-components=1 && \
    rm /tmp/spark.tgz

USER airflow

RUN pip install --no-cache-dir --no-deps \
    apache-airflow-providers-apache-spark==4.7.1 \
    --timeout 120 --retries 10

RUN pip install --no-cache-dir apache-airflow-providers-amazon==8.19.0 --timeout 120 --retries 10
RUN pip install --no-cache-dir boto3==1.34.0 --timeout 120 --retries 10
RUN pip install --no-cache-dir psycopg2-binary==2.9.9 --timeout 120 --retries 10
RUN pip install --no-cache-dir pandas==2.0.3 --timeout 120 --retries 10
RUN pip install --no-cache-dir pyarrow==14.0.2 --timeout 120 --retries 10
RUN pip install --no-cache-dir grpcio-status --timeout 120 --retries 10