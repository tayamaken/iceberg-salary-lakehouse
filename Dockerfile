FROM python:3.12.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl poppler-utils fonts-dejavu-core && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
COPY vendor/ /opt/vendor/
RUN if [ -f /opt/vendor/pyspark-3.5.7.tar.gz ]; then pip install --no-cache-dir /opt/vendor/pyspark-3.5.7.tar.gz; fi && for wheel in /opt/vendor/*.whl; do if [ -f "$wheel" ]; then pip install --no-deps "$wheel"; fi; done && pip install --no-cache-dir -r requirements.txt
RUN mkdir -p /opt/iceberg && curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar -o /opt/iceberg/iceberg.jar && curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/xerial/sqlite-jdbc/3.50.3.0/sqlite-jdbc-3.50.3.0.jar -o /opt/iceberg/sqlite.jar
ENTRYPOINT ["python"]
