FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Bake the S3A + Delta jars into PySpark so jobs start fast and work offline.
# Versions match Spark 3.5.x (Hadoop 3.3.4) and Delta 3.2.x.
RUN set -eux; \
    JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    MAVEN=https://repo1.maven.org/maven2; \
    curl -fsSL -o "$JARS/hadoop-aws-3.3.4.jar" "$MAVEN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"; \
    curl -fsSL -o "$JARS/aws-java-sdk-bundle-1.12.262.jar" "$MAVEN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"; \
    curl -fsSL -o "$JARS/delta-spark_2.12-3.2.1.jar" "$MAVEN/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar"; \
    curl -fsSL -o "$JARS/delta-storage-3.2.1.jar" "$MAVEN/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar"

ENV PYTHONPATH=/app
CMD ["bash"]
