"""
DAG: entrenar el modelo de retraso de vuelos en el cluster Spark, logueando a MLflow.

Cómo funciona:
  - Airflow corre en su propio contenedor, pero tiene el CLI de Docker instalado y
    el socket /var/run/docker.sock montado, así que puede lanzar `docker exec spark-master ...`.
  - El paso real ejecuta `spark-submit` dentro de `spark-master`, conectándose al
    cluster (master + workers) que ya están en docker-compose. Es decir, el job
    NO corre dentro del pod de Airflow: corre en el cluster Spark.
  - El script train_with_mlflow.py loguea parámetros, métricas y referencia al
    modelo en MLflow (servicio http://mlflow:5500 dentro de la red Compose).

Programación:
  - Manual por defecto (schedule=None). Cambia a cron si quieres reentrenamientos
    periódicos: schedule="0 3 * * 0"  (cada domingo a las 03:00).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "gisd",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

SPARK_SUBMIT_CMD = r"""
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --total-executor-cores 4 --executor-cores 2 \
  --executor-memory 2G --driver-memory 2G \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.4.1 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  --conf spark.executorEnv.MLFLOW_TRACKING_URI=http://mlflow:5500 \
  --conf spark.executorEnv.MLFLOW_S3_ENDPOINT_URL=http://minio:9000 \
  --conf spark.executorEnv.AWS_ACCESS_KEY_ID=admin \
  --conf spark.executorEnv.AWS_SECRET_ACCESS_KEY=password123 \
  --conf spark.yarn.appMasterEnv.MLFLOW_TRACKING_URI=http://mlflow:5500 \
  --conf spark.driver.extraJavaOptions=-DMLFLOW_TRACKING_URI=http://mlflow:5500 \
  /opt/data/train_with_mlflow.py
"""

with DAG(
    dag_id="train_flight_delay_model",
    description="Entrena el RandomForest en el cluster Spark y loguea a MLflow",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,        # ejecútalo manualmente desde la UI
    catchup=False,
    tags=["spark", "mlflow", "flight-delay"],
) as dag:

    install_mlflow = BashOperator(
        task_id="install_mlflow_in_spark_master",
        bash_command=(
            "docker exec spark-master pip install --quiet --break-system-packages "
            "mlflow==2.17.2 boto3==1.35.36 || true"
        ),
        doc_md="Instala el cliente MLflow dentro del contenedor spark-master (driver). "
               "Se usa --break-system-packages porque la imagen oficial de Spark "
               "está protegida con PEP 668. Idempotente.",
    )

    train = BashOperator(
        task_id="spark_submit_train_with_mlflow",
        bash_command=SPARK_SUBMIT_CMD,
        env={
            "MLFLOW_TRACKING_URI": "http://mlflow:5500",
            "MLFLOW_TRIGGER": "airflow",
        },
        doc_md="Lanza el entrenamiento dentro del cluster Spark (master+workers) "
               "mediante `docker exec spark-master spark-submit`. El driver corre "
               "en el contenedor master y los executors en los workers.",
    )

    install_mlflow >> train
