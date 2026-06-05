FROM python:3.11-slim

RUN pip install --no-cache-dir \
    mlflow==2.17.2 \
    boto3==1.35.36 \
    psycopg2-binary==2.9.9 \
 && apt-get update && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/*

EXPOSE 5500

# Backend: SQLite local (en /mlflow). Artefactos: MinIO/S3 (bucket mlflow).
CMD ["sh","-c","\
  mlflow server \
    --host 0.0.0.0 --port 5500 \
    --backend-store-uri sqlite:////mlflow/mlflow.db \
    --default-artifact-root s3://mlflow/ \
    --serve-artifacts"]
