FROM apache/airflow:2.8.1

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && \
    mkdir -p /opt/airflow/jars && \
    curl -fsSL -o /opt/airflow/jars/postgresql-42.7.2.jar \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.2/postgresql-42.7.2.jar && \
    apt-get purge -y curl && \
    apt-get autoremove -y && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    chown -R airflow:0 /opt/airflow/jars

USER airflow
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYTHONPATH=/opt/airflow/src
ENV POSTGRES_JDBC_JAR=/opt/airflow/jars/postgresql-42.7.2.jar
