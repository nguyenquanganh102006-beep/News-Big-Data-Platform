FROM apache/hadoop:3.4.1 AS hadoop
FROM maven:3.9.9-eclipse-temurin-17 AS java
FROM python:3.11-slim-bookworm
ENV PYTHONPATH=/app/src:/app PYTHONUNBUFFERED=1 JAVA_HOME=/opt/java/openjdk HADOOP_HOME=/opt/hadoop POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 SPARK_LOCAL_IP=127.0.0.1
ENV PATH=/opt/java/openjdk/bin:/opt/hadoop/bin:$PATH
WORKDIR /app
RUN pip install --no-cache-dir requests beautifulsoup4 trafilatura==2.4.0 geonamescache==3.0.1 feedparser langdetect==1.0.9 pandas pyarrow polars python-dotenv pydantic duckdb pytz scikit-learn redis kafka-python==2.2.15 psutil
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=hadoop /opt/hadoop /opt/hadoop
RUN pip install --no-cache-dir pyspark==3.5.5
RUN pip install --no-cache-dir fastembed==0.9.1
RUN pip install --no-cache-dir duckdb==1.5.6 polars==2.0.0 pyarrow==25.0.0 scikit-learn==1.7.2 numpy==2.2.6 scipy==1.15.3 onnxruntime==1.23.2
