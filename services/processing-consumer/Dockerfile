FROM python:3.11.18-slim-trixie@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

WORKDIR /app

COPY shared/python /shared/python

# Install pinned build dependencies.
RUN pip install --no-cache-dir \
    -c /shared/python/requirements.lock \
    setuptools wheel packaging

# Install the shared package.
RUN pip install --no-cache-dir \
    --no-build-isolation \
    -c /shared/python/requirements.lock \
    -e /shared/python

# Install service dependencies.
COPY services/processing-consumer/requirements.txt .
RUN pip install --no-cache-dir \
    -c /shared/python/requirements.lock \
    -r requirements.txt \
    && pip check

COPY services/processing-consumer/src /app/src

WORKDIR /app/src

CMD ["python", "consumer.py"]
