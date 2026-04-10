FROM bitnami/spark:3.5.1
USER root
WORKDIR /app
COPY batch/requirements.txt /app/batch/requirements.txt
RUN pip install --no-cache-dir -r /app/batch/requirements.txt
COPY common/ /app/common/
COPY batch/ /app/batch/
