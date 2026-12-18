# Qualified on 2026-12-18; maintain a separate dependency environment.
FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88
USER root
COPY services/superset/requirements.lock /opt/fleet-bi/requirements.lock
COPY tools/superset/requirements-candidate.txt /opt/fleet-bi/requirements-candidate.txt
RUN uv --no-cache pip install --python /app/.venv/bin/python \
      -c /opt/fleet-bi/requirements.lock -r /opt/fleet-bi/requirements-candidate.txt \
    && uv --no-cache pip check --python /app/.venv/bin/python
COPY services/superset/src/ /opt/fleet-bi/
RUN /app/.venv/bin/python /opt/fleet-bi/check_versions.py
ENV SUPERSET_CONFIG_PATH=/opt/fleet-bi/superset_config.py
ENV PATH=/app/.venv/bin:$PATH
USER superset
