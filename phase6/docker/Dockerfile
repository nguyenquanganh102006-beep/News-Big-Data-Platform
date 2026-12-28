FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENTRYPOINT ["python","-m","phase6.benchmark.runner"]
