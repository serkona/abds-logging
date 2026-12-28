ARG SUPERSET_IMAGE
FROM ${SUPERSET_IMAGE}
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache-dir clickhouse-connect==0.8.8
COPY start.sh dashboard.py /app/
USER superset
ENTRYPOINT ["/bin/bash", "/app/start.sh"]
