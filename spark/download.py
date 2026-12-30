"""Bundle the matching Spark Kafka connector and runtime dependencies at build time."""

import time
import urllib.request
from pathlib import Path

for group, name, version in [
    ("org.apache.spark", "spark-sql-kafka-0-10_2.12", "3.5.7"),
    ("org.apache.spark", "spark-token-provider-kafka-0-10_2.12", "3.5.7"),
    ("org.apache.kafka", "kafka-clients", "3.4.1"),
    ("org.apache.commons", "commons-pool2", "2.11.1"),
]:
    filename = f"{name}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{name}/{version}/{filename}"
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                Path(filename).write_bytes(response.read())
            break
        except OSError:
            if attempt == 3:
                raise
            time.sleep(5)
