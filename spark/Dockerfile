FROM python:3.12-slim-bookworm AS jars
WORKDIR /jars
COPY spark/download.py /tmp/download.py
RUN python /tmp/download.py

FROM apache/spark:3.5.7-python3
USER root
RUN python3 -m pip install --no-cache-dir 'psycopg[binary]==3.2.10' && mkdir /state && chown 185:0 /state
COPY --from=jars /jars/ /opt/spark/jars/
COPY spark /app/spark
COPY debezium/__init__.py /app/debezium/__init__.py
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit","--master","local[2]","--driver-memory","768m","/app/spark/job.py"]
