# Build context: phase3/engines. Reuse exactly the Python environment of Phase 2.
FROM a2p2full AS connectors
RUN pip install --no-cache-dir --no-deps apache-flink-libraries==1.20.1 && \
    ln -s /usr/local/lib/python3.11/site-packages/pyflink/lib /opt/flink-lib && \
    test -f /opt/flink-lib/flink-dist-1.20.1.jar
RUN python - <<'PY'
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
http = requests.Session()
http.mount("https://", HTTPAdapter(max_retries=4))
for folder, package, version in [
    ("/opt/flink-lib","flink/flink-sql-connector-kafka","3.3.0-1.20"),
    ("/opt/flink-lib","flink/flink-connector-base","1.20.1"),
    ("/opt/spark-kafka","spark/spark-sql-kafka-0-10_2.12","3.5.5"),
    ("/opt/spark-kafka","spark/spark-token-provider-kafka-0-10_2.12","3.5.5"),
    ("/opt/spark-kafka","kafka/kafka-clients","3.4.1"),
    ("/opt/spark-kafka","commons/commons-pool2","2.11.1"),
]:
    name = package.split("/")[-1] + "-" + version + ".jar"
    dest = Path(folder) / name
    dest.parent.mkdir(exist_ok=True)
    res = http.get(f"https://repo.maven.apache.org/maven2/org/apache/{package}/{version}/{name}", timeout=90)
    res.raise_for_status()
    dest.write_bytes(res.content)
PY
FROM connectors
COPY FlinkBridge.java /opt/phase3/
RUN javac -cp '/opt/flink-lib/*' /opt/phase3/FlinkBridge.java
