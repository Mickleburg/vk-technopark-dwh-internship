FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/opt/java
USER airflow
RUN pip install --no-cache-dir apache-airflow==2.10.5 pyspark==3.5.4 \
    boto3==1.36.3 confluent-kafka==2.8.0
WORKDIR /opt/airflow
