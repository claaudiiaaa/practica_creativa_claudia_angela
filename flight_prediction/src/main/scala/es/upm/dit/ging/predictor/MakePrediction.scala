package es.upm.dit.ging.predictor
 
import java.net.InetSocketAddress
import java.time.LocalDate
 
import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.PreparedStatement
import org.apache.spark.ml.classification.RandomForestClassificationModel
import org.apache.spark.ml.feature.{Bucketizer, StringIndexerModel, VectorAssembler}
import org.apache.spark.sql.functions.{concat, from_json, lit, struct, to_json}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.{DataTypes, StructType}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
 
/**
 * Job de predicción en streaming — Práctica GISD 2026 Parte II.
 *
 *  Lee peticiones de un topic Kafka, aplica el modelo RandomForest cargado
 *  desde MinIO/Iceberg, y publica el resultado en otro topic Kafka mientras
 *  persiste también en Cassandra.
 *
 *  La integración con Cassandra usa el driver Java oficial de DataStax
 *  dentro de un foreachPartition para evitar la dependencia de
 *  spark-cassandra-connector (que aún no tiene release estable para
 *  Spark 4.1).
 *
 *  Configuración por variables de entorno (ver README de la práctica).
 */
object MakePrediction {
 
  // ---------------------------------------------------------------
  //   Helpers
  // ---------------------------------------------------------------
  private def env(name: String, default: String): String =
    sys.env.getOrElse(name, default)
 
  private def envOrFail(name: String): String =
    sys.env.getOrElse(name,
      throw new IllegalStateException(s"Missing required env var: $name"))
 
  // ---------------------------------------------------------------
  //   Main
  // ---------------------------------------------------------------
  def main(args: Array[String]): Unit = {
    println("Flight predictor (streaming) starting...")
 
    // ---- Configuración ----
    val kafkaBootstrap   = env("KAFKA_BOOTSTRAP",      "kafka:9092")
    val cassandraHost    = env("CASSANDRA_HOST",       "cassandra")
    val cassandraPort    = env("CASSANDRA_PORT",       "9042").toInt
    val cassandraDC      = env("CASSANDRA_DC",         "datacenter1")
    val cassandraKs      = env("CASSANDRA_KEYSPACE",   "flights")
    val modelsBase       = env("MODELS_BASE_PATH",     "s3a://lakehouse/models")
    val requestTopic     = env("KAFKA_REQUEST_TOPIC",  "flight-delay-ml-request")
    val responseTopic    = env("KAFKA_RESPONSE_TOPIC", "flight-delay-ml-response")
    val checkpointBase   = env("CHECKPOINT_BASE",      "s3a://lakehouse/checkpoints")
 
    // ---- SparkSession ----
    // Las configs S3A/Iceberg se inyectan por --conf en el spark-submit.
    val spark = SparkSession.builder()
      .appName("FlightDelayPrediction")
      .getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
 
    // ---- Carga de los artefactos del modelo desde el Lakehouse ----
    println(s"Loading model artifacts from $modelsBase ...")
 
    val arrivalBucketizer = Bucketizer.load(s"$modelsBase/arrival_bucketizer_2.0.bin")
 
    val indexedColumns = Seq("Carrier", "Origin", "Dest", "Route")
    val stringIndexerModels: Map[String, StringIndexerModel] = indexedColumns
      .map(c => c -> StringIndexerModel.load(s"$modelsBase/string_indexer_model_$c.bin"))
      .toMap
 
    val vectorAssembler =
      VectorAssembler.load(s"$modelsBase/numeric_vector_assembler.bin")
 
    val rfc = RandomForestClassificationModel.load(
      s"$modelsBase/spark_random_forest_classifier.flight_delays.5.0.bin")
 
    println("Model artifacts loaded.")
 
    // ---- Esquema de los mensajes que llegan por Kafka ----
    val requestSchema = new StructType()
      .add("Origin",     DataTypes.StringType)
      .add("FlightNum",  DataTypes.StringType)
      .add("DayOfWeek",  DataTypes.IntegerType)
      .add("DayOfYear",  DataTypes.IntegerType)
      .add("DayOfMonth", DataTypes.IntegerType)
      .add("Dest",       DataTypes.StringType)
      .add("DepDelay",   DataTypes.DoubleType)
      .add("Timestamp",  DataTypes.TimestampType)
      .add("FlightDate", DataTypes.DateType)
      .add("Carrier",    DataTypes.StringType)
      .add("UUID",       DataTypes.StringType)
      .add("Distance",   DataTypes.DoubleType)
 
    // ---- Lectura del topic de peticiones ----
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe",       requestTopic)
      .option("startingOffsets", "latest")
      .option("failOnDataLoss",  "false")
      .load()
 
    val flights = raw
      .selectExpr("CAST(value AS STRING) AS json")
      .select(from_json($"json", requestSchema).as("flight"))
      .select("flight.*")
      .withColumn("Route", concat($"Origin", lit("-"), $"Dest"))
 
    // ---- Pipeline de features (igual que en entrenamiento) ----
    val withIndexes = indexedColumns.foldLeft(flights) { (df, colName) =>
      stringIndexerModels(colName).transform(df)
    }
 
    val vectorized = vectorAssembler
      .setHandleInvalid("keep")
      .transform(withIndexes)
 
    val predictionsRaw = rfc.transform(vectorized)
 
    val predictions = predictionsRaw
      .drop("Carrier_index", "Origin_index", "Dest_index", "Route_index",
            "Features_vec", "rawPrediction", "probability")
      .select(
        $"UUID",
        $"FlightDate",
        $"Carrier",
        $"Origin",
        $"Dest",
        $"FlightNum",
        $"DepDelay",
        $"Distance",
        $"Timestamp",
        $"Prediction"
      )
 
    // ============================================================
    //   Sink #1 — Kafka (lo lee el cliente vía Flask + WebSocket)
    // ============================================================
    val kafkaQuery = predictions
      .select(
        $"UUID".cast("string").as("key"),
        to_json(struct("*")).as("value")
      )
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("topic",                   responseTopic)
      .option("checkpointLocation",      s"$checkpointBase/kafka-response")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime("2 seconds"))
      .start()
 
    // ============================================================
    //   Sink #2 — Cassandra (driver Java directo en foreachPartition)
    // ============================================================
    val cassandraQuery = predictions
      .writeStream
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        if (!batchDF.isEmpty) {
          batchDF.foreachPartition { partition: Iterator[Row] =>
            // Una sesión Cassandra por partición — barata y reutilizable.
            val session: CqlSession = CqlSession.builder()
              .addContactPoint(new InetSocketAddress(cassandraHost, cassandraPort))
              .withLocalDatacenter(cassandraDC)
              .withKeyspace(cassandraKs)
              .build()
 
            try {
              val ps: PreparedStatement = session.prepare(
                """INSERT INTO predictions
                  | (uuid, flightdate, carrier, origin, dest, flightnum,
                  |  depdelay, distance, timestamp, prediction)
                  |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
              )
 
              partition.foreach { row =>
                val flightDate: LocalDate =
                  Option(row.getAs[java.sql.Date]("FlightDate"))
                    .map(_.toLocalDate)
                    .orNull
 
                val timestamp: java.time.Instant =
                  Option(row.getAs[java.sql.Timestamp]("Timestamp"))
                    .map(_.toInstant)
                    .orNull
 
                session.execute(ps.bind(
                  row.getAs[String]("UUID"),
                  flightDate,
                  row.getAs[String]("Carrier"),
                  row.getAs[String]("Origin"),
                  row.getAs[String]("Dest"),
                  row.getAs[String]("FlightNum"),
                  java.lang.Double.valueOf(row.getAs[Double]("DepDelay")),
                  java.lang.Double.valueOf(row.getAs[Double]("Distance")),
                  timestamp,
                  java.lang.Double.valueOf(row.getAs[Double]("Prediction"))
                ))
              }
            } finally {
              session.close()
            }
          }
        }
      }
      .option("checkpointLocation", s"$checkpointBase/cassandra-predictions")
      .outputMode("update")
      .trigger(Trigger.ProcessingTime("2 seconds"))
      .start()
 
    // ============================================================
    //   Sink #3 — Console (debug)
    // ============================================================
    val consoleQuery = predictions
      .writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .start()
 
    // Espera bloqueante a que termine cualquiera de los streams
    spark.streams.awaitAnyTermination()
  }
}