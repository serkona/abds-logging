ARG AIRFLOW_IMAGE
FROM ${AIRFLOW_IMAGE}
RUN pip install --no-cache-dir confluent-kafka==2.16.1
COPY start.sh /opt/airflow/start.sh
CMD ["bash", "/opt/airflow/start.sh"]
