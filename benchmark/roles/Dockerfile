ARG BASE_IMAGE=news-benchmark-worker:latest
FROM ${BASE_IMAGE}
WORKDIR /project
COPY pyproject.toml /project/pyproject.toml
COPY src /project/src
COPY benchmark/roles /project/benchmark/roles
RUN pip install --no-cache-dir \
    polars==2.0.0 pyarrow==25.0.1 duckdb==1.5.6 \
    fastembed==0.9.1 scikit-learn==1.7.2 geonamescache==3.0.1 \
    onnxruntime==1.23.2 pydantic==2.14.1 kafka-python==2.2.15 \
    psutil==7.2.2 \
    && pip install --no-cache-dir /project
ENV PYTHONPATH=/project/src PYTHONUTF8=1 POLARS_MAX_THREADS=2 OMP_NUM_THREADS=2
