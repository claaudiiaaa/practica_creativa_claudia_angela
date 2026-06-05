#!/usr/bin/env python
"""
Entrenamiento del modelo de predicción de retraso de vuelos — GISD 2026 Parte II.
 
Cambios respecto a Parte I:
  - Lee los datos de entrenamiento desde Apache Iceberg (catálogo `lakehouse`
    sobre MinIO/S3), no desde un archivo JSONL local.
  - Persiste todos los artefactos (bucketizer, indexers, vector assembler,
    modelo RandomForest) en MinIO bajo `s3a://lakehouse/models/`.
  - Configurable por variables de entorno; sin paths hardcoded.
 
Cómo invocarlo:
    spark-submit --master spark://spark-master:7077 \\
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.6.1,\\
                   org.apache.hadoop:hadoop-aws:3.3.6 \\
        train_spark_mllib_model.py
"""
 
import os
import sys
 
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    concat,
    lit,
    udf,
)
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
 
# --- Iceberg / S3 / MinIO endpoints (override por env vars) ---
WAREHOUSE        = os.environ.get("LAKEHOUSE_WAREHOUSE", "s3a://lakehouse/warehouse")
S3_ENDPOINT      = os.environ.get("S3_ENDPOINT",         "http://minio:9000")
S3_ACCESS_KEY    = os.environ.get("S3_ACCESS_KEY",       "admin")
S3_SECRET_KEY    = os.environ.get("S3_SECRET_KEY",       "password123")
TRAINING_TABLE   = os.environ.get("ICEBERG_TRAINING_TABLE",
                                  "lakehouse.flights.training_data")
MODELS_BASE_PATH = os.environ.get("MODELS_BASE_PATH",    "s3a://lakehouse/models")
 
 
def build_spark() -> SparkSession:
    """Construye una SparkSession con Iceberg + S3A configurados.
 
    Cuando se lanza con spark-submit estas configs ya pueden venir desde
    spark-defaults.conf, pero las dejamos también aquí para que el script
    sea ejecutable en standalone (notebooks, tests locales, Airflow)."""
    return (
        SparkSession.builder
        .appName("train_spark_mllib_model")
        # Iceberg
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", WAREHOUSE)
        # S3A → MinIO
        .config("spark.hadoop.fs.s3a.endpoint",          S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",        S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",        S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
 
 
def main() -> None:
    # ============================================================
    #   MLflow: arranque del run
    # ============================================================
    import mlflow

    mlflow_uri = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5500")
    mlflow.set_tracking_uri(mlflow_uri)
    mlflow.set_experiment("flight-delay")
    mlflow_run = mlflow.start_run(run_name="train_random_forest")
    print(f"MLflow tracking URI: {mlflow_uri}")
    print(f"MLflow run_id: {mlflow_run.info.run_id}")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
 
    # ============================================================
    #   1. Lectura de los datos desde Iceberg
    # ============================================================
    # Si la tabla aún no existe, lánzalo desde el script bootstrap_iceberg.py.
    print(f"Reading training data from Iceberg table: {TRAINING_TABLE}")
    features = spark.read.format("iceberg").load(TRAINING_TABLE)
    features.printSchema()
    print(f"Total training rows: {features.count()}")
 
    # ============================================================
    #   2. Limpieza y feature engineering
    # ============================================================
    # Comprobar nulls antes de meterlo en MLlib
    null_counts = [
        (c, features.where(features[c].isNull()).count())
        for c in features.columns
    ]
    cols_with_nulls = [pair for pair in null_counts if pair[1] > 0]
    if cols_with_nulls:
        print(f"Columns with nulls (will be filtered): {cols_with_nulls}")
 
    features = features.filter(features.ArrDelay.isNotNull())
 
    # Añadir Route como concatenación de Origin-Dest
    features_with_route = features.withColumn(
        "Route", concat(features.Origin, lit("-"), features.Dest)
    )
 
    # ============================================================
    #   3. Bucketizer sobre ArrDelay (target multiclase)
    # ============================================================
    from pyspark.ml.feature import Bucketizer
 
    splits = [-float("inf"), -15.0, 0.0, 30.0, float("inf")]
    arrival_bucketizer = Bucketizer(
        splits=splits,
        inputCol="ArrDelay",
        outputCol="ArrDelayBucket",
    )
    bucketizer_path = f"{MODELS_BASE_PATH}/arrival_bucketizer_2.0.bin"
    arrival_bucketizer.write().overwrite().save(bucketizer_path)
    print(f"Saved bucketizer → {bucketizer_path}")
 
    ml_bucketized_features = arrival_bucketizer.transform(features_with_route)
 
    # ============================================================
    #   4. StringIndexer para columnas categóricas
    # ============================================================
    from pyspark.ml.feature import StringIndexer
 
    string_columns = ["Carrier", "Origin", "Dest", "Route"]
    for col_name in string_columns:
        indexer = StringIndexer(
            inputCol=col_name,
            outputCol=f"{col_name}_index",
            handleInvalid="keep",
        )
        indexer_model = indexer.fit(ml_bucketized_features)
        out_path = f"{MODELS_BASE_PATH}/string_indexer_model_{col_name}.bin"
        indexer_model.write().overwrite().save(out_path)
        ml_bucketized_features = indexer_model.transform(ml_bucketized_features)
        print(f"Saved indexer for {col_name} → {out_path}")
 
    # ============================================================
    #   5. VectorAssembler con las features numéricas + indexadas
    # ============================================================
    from pyspark.ml.feature import VectorAssembler
 
    numeric_cols = [
        "DepDelay",
        "Distance",
        "DayOfMonth",
        "DayOfWeek",
        "DayOfYear",
    ]
    indexed_cols = [f"{c}_index" for c in string_columns]
 
    vector_assembler = VectorAssembler(
        inputCols=numeric_cols + indexed_cols,
        outputCol="Features_vec",
        handleInvalid="keep",
    )
    final_vectorized_features = vector_assembler.transform(ml_bucketized_features)
 
    assembler_path = f"{MODELS_BASE_PATH}/numeric_vector_assembler.bin"
    vector_assembler.write().overwrite().save(assembler_path)
    print(f"Saved vector assembler → {assembler_path}")
 
    # Drop the index columns para mantener compatibilidad con el job de streaming
    for col_name in indexed_cols:
        final_vectorized_features = final_vectorized_features.drop(col_name)
 
    # ============================================================
    #   6. RandomForestClassifier
    # ============================================================
    from pyspark.ml.classification import RandomForestClassifier
 
    rfc = RandomForestClassifier(
        featuresCol="Features_vec",
        labelCol="ArrDelayBucket",
        predictionCol="Prediction",
        maxBins=4657,
        maxMemoryInMB=1024,
    )

    # ---- MLflow: log de hiperparámetros e info del dataset ----
    mlflow.log_params({
        "algorithm": "RandomForestClassifier",
        "maxBins": 4657,
        "maxMemoryInMB": 1024,
        "numTrees_default": rfc.getNumTrees(),
        "maxDepth_default": rfc.getMaxDepth(),
        "training_rows": features.count(),
        "training_table": TRAINING_TABLE,
        "warehouse": WAREHOUSE,
    })
 
    print("Fitting RandomForest model...")
    model = rfc.fit(final_vectorized_features)
 
    model_output_path = (
        f"{MODELS_BASE_PATH}/spark_random_forest_classifier.flight_delays.5.0.bin"
    )
    model.write().overwrite().save(model_output_path)
    print(f"Saved RF model → {model_output_path}")
 
    # ============================================================
    #   7. Evaluación (muestra de control)
    # ============================================================
    from pyspark.ml.evaluation import MulticlassClassificationEvaluator
 
    predictions = model.transform(final_vectorized_features)
    evaluator = MulticlassClassificationEvaluator(
        predictionCol="Prediction",
        labelCol="ArrDelayBucket",
        metricName="accuracy",
    )
    accuracy = evaluator.evaluate(predictions)
    print(f"Training-set accuracy = {accuracy:.4f}")

    # ---- MLflow: log de métrica y artefacto (referencia al modelo en MinIO) ----
    mlflow.log_metric("training_accuracy", float(accuracy))
    mlflow.set_tag("model_uri_s3", model_output_path)
    mlflow.set_tag("engine", "spark-mllib")
    mlflow.set_tag("triggered_by", os.environ.get("MLFLOW_TRIGGER", "manual"))
    print(f"Logged to MLflow: accuracy={accuracy:.4f}, model_uri={model_output_path}")
 
    predictions.groupBy("Prediction").count().show()
    predictions.sample(False, 0.001, 18).orderBy("CRSDepTime").show(6)
 
    mlflow.end_run()
    spark.stop()
 
 
if __name__ == "__main__":
    main()
 