#!/usr/bin/env python
"""
Bootstrap del Lakehouse Iceberg — Práctica GISD 2026 Parte II.
 
Carga el dataset original `simple_flight_delay_features.jsonl.bz2` (el mismo
que se descarga con `resources/download_data.sh`) en una tabla Iceberg
sobre MinIO/S3.
 
Este script se ejecuta UNA SOLA VEZ, antes del primer entrenamiento.
Después de eso, `train_spark_mllib_model.py` siempre lee de Iceberg y nunca
del archivo plano.
 
Cómo lanzarlo:
    # 1. Asegúrate de que MinIO está arriba y existe el bucket `lakehouse`
    #    (créalo desde la consola http://localhost:9001 o con `mc mb`).
    # 2. Descarga el dataset:
    #        bash resources/download_data.sh
    # 3. Lanza este script en el cluster Spark:
    #        spark-submit --master spark://spark-master:7077 \\
    #            --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.6.1,\\
    #                       org.apache.hadoop:hadoop-aws:3.3.6 \\
    #            bootstrap_iceberg.py /opt/data/simple_flight_delay_features.jsonl.bz2
 
El parámetro posicional es la ruta al archivo JSONL dentro del contenedor
del driver. Si no lo pasas, usa la ruta por defecto.
"""
 
from __future__ import annotations
 
import os
import sys
 
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
 
# ============================================================
#   Configuración (env vars con defaults razonables)
# ============================================================
WAREHOUSE      = os.environ.get("LAKEHOUSE_WAREHOUSE", "s3a://lakehouse/warehouse")
S3_ENDPOINT    = os.environ.get("S3_ENDPOINT",         "http://minio:9000")
S3_ACCESS_KEY  = os.environ.get("S3_ACCESS_KEY",       "admin")
S3_SECRET_KEY  = os.environ.get("S3_SECRET_KEY",       "password123")
NAMESPACE      = os.environ.get("ICEBERG_NAMESPACE",   "lakehouse.flights")
TRAINING_TABLE = os.environ.get("ICEBERG_TRAINING_TABLE",
                                "lakehouse.flights.training_data")
 
DEFAULT_INPUT = "s3a://lakehouse/simple_flight_delay_features.jsonl.bz2"
 
 
# ============================================================
#   Esquema del dataset (Bureau of Transportation Statistics)
#   El JSON de origen no garantiza tipos, así que forzamos el
#   esquema explícitamente — Iceberg lo congela en su metadata.
# ============================================================
TRAINING_SCHEMA = StructType([
    StructField("ArrDelay",   DoubleType(),    True),
    StructField("CRSArrTime", TimestampType(), True),
    StructField("CRSDepTime", TimestampType(), True),
    StructField("Carrier",    StringType(),    True),
    StructField("DayOfMonth", IntegerType(),   True),
    StructField("DayOfWeek",  IntegerType(),   True),
    StructField("DayOfYear",  IntegerType(),   True),
    StructField("DepDelay",   DoubleType(),    True),
    StructField("Dest",       StringType(),    True),
    StructField("Distance",   DoubleType(),    True),
    StructField("FlightDate", DateType(),      True),
    StructField("FlightNum",  StringType(),    True),
    StructField("Origin",     StringType(),    True),
])
 
 
def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("bootstrap_iceberg")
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
        # Workaround para los defaults con sufijo "s" en hadoop-aws 3.3.6
        # (HADOOP-18781 y derivados). Todos en milisegundos, integer puro.
        # Si usas hadoop-aws 3.4.1+ estos overrides son inocuos.
        .config("spark.hadoop.fs.s3a.connection.request.timeout",     "60000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout",   "5000")
        .config("spark.hadoop.fs.s3a.connection.timeout",             "200000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime",          "60000")
        .config("spark.hadoop.fs.s3a.connection.idle.time",           "60000")
        .config("spark.hadoop.fs.s3a.connection.ttl",                 "300000")
        .config("spark.hadoop.fs.s3a.connection.acquisition.timeout", "60000")
        .config("spark.hadoop.fs.s3a.multipart.purge.age",            "86400000")
        # Si ya estás en hadoop-aws 3.4.1+ (SDK v2), también necesitas:
        .config("spark.hadoop.fs.s3a.endpoint.region",                "us-east-1")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )
 
 
def main() -> None:
    input_path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_INPUT
    print(f"Source file: {input_path}")
    print(f"Target table: {TRAINING_TABLE}")
    print(f"Warehouse:    {WAREHOUSE}")
 
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
 
    # 1) Crea el namespace si no existe (idempotente)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
 
    # 2) Lee el JSONL con esquema explícito
    raw = (
        spark.read
        .schema(TRAINING_SCHEMA)
        .json(input_path)
    )
    total = raw.count()
    print(f"Read {total} rows from source file")
 
    if total == 0:
        print("ERROR: source file is empty or unreadable", file=sys.stderr)
        spark.stop()
        sys.exit(1)
 
    raw.printSchema()
    raw.show(5, truncate=False)
 
    # 3) Crea (o recrea) la tabla Iceberg, particionada por mes de FlightDate.
    #    Particionar por months(FlightDate) acelera muchísimo las consultas
    #    típicas de la práctica (filtrar por fecha, time-travel por snapshot).
    spark.sql(f"DROP TABLE IF EXISTS {TRAINING_TABLE}")
    spark.sql(f"""
        CREATE TABLE {TRAINING_TABLE} (
            ArrDelay   DOUBLE,
            CRSArrTime TIMESTAMP,
            CRSDepTime TIMESTAMP,
            Carrier    STRING,
            DayOfMonth INT,
            DayOfWeek  INT,
            DayOfYear  INT,
            DepDelay   DOUBLE,
            Dest       STRING,
            Distance   DOUBLE,
            FlightDate DATE,
            FlightNum  STRING,
            Origin     STRING
        )
        USING iceberg
        PARTITIONED BY (months(FlightDate))
        TBLPROPERTIES (
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd',
            'format-version' = '2'
        )
    """)
 
    # 4) Inserta los datos
    raw.writeTo(TRAINING_TABLE).append()
 
    # 5) Verificación de la carga
    loaded = spark.read.format("iceberg").load(TRAINING_TABLE)
    loaded_count = loaded.count()
    print(f"Inserted into Iceberg table: {loaded_count} rows")
 
    if loaded_count != total:
        print(f"WARNING: source had {total} rows, table has {loaded_count}",
              file=sys.stderr)
 
    print("\nSnapshot history:")
    spark.sql(f"SELECT * FROM {TRAINING_TABLE}.snapshots").show(truncate=False)
 
    print("\nSample rows after load:")
    loaded.show(5, truncate=False)
 
    spark.stop()
    print("Bootstrap completed successfully.")
 
 
if __name__ == "__main__":
    main()