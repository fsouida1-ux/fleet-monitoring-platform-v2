FROM python:3.11.18-slim-trixie@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34
WORKDIR /app
COPY shared/python /shared/python
RUN pip install --no-cache-dir -c /shared/python/requirements.lock setuptools wheel packaging \
    && pip install --no-cache-dir --no-build-isolation -c /shared/python/requirements.lock -e /shared/python \
    && pip install --no-cache-dir -c /shared/python/requirements.lock kafka-python psycopg2-binary \
       -r /shared/python/requirements-analytics.lock && pip check
COPY services/analytics-consumer/src /app/src
WORKDIR /app/src
CMD ["python", "analytics_consumer.py"]
