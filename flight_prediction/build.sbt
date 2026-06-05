// =====================================================================
//   flight_prediction/build.sbt
//
//   Práctica GISD 2026 Parte II — versión refactorizada.
//
//   Cambios respecto a la versión de Parte I:
//     - Scala 2.13 (Spark 4.x dropped 2.12 support)
//     - Spark 4.1.1
//     - Eliminado mongo-spark-connector
//     - Añadido DataStax Java driver para Cassandra (sin spark-cassandra-connector)
//     - Spark deps en "provided" porque ya están en el cluster
//     - sbt-assembly para producir un fat-JAR ejecutable
//
//   Compilación recomendada (sin instalar sbt en el host):
//     docker run --rm \
//       -v ~/practica_creativa/flight_prediction:/work -w /work \
//       -v ~/.ivy2:/root/.ivy2 \
//       -v ~/.sbt:/root/.sbt \
//       sbtscala/scala-sbt:eclipse-temurin-jammy-17.0.10_7_1.10.7_2.13.13 \
//       sbt clean assembly
// =====================================================================
 
name         := "flight_prediction"
version      := "0.2"
scalaVersion := "2.13.14"
 
val sparkVersion = "4.1.1"
 
Compile / mainClass := Some("es.upm.dit.ging.predictor.MakePrediction")
 
resolvers ++= Seq(
  "apache-snapshots" at "https://repository.apache.org/snapshots/"
)
 
libraryDependencies ++= Seq(
  // Spark — provided: ya están en el cluster, no se empaquetan en el JAR.
  "org.apache.spark" %% "spark-core"           % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"            % sparkVersion % "provided",
  "org.apache.spark" %% "spark-mllib"          % sparkVersion % "provided",
  "org.apache.spark" %% "spark-streaming"      % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion % "provided",
 
  // Cassandra: driver Java oficial DataStax. Lo bundleamos en el assembly.
  "com.datastax.oss" % "java-driver-core" % "4.17.0",
 
  // SLF4J para que el driver no proteste por "no binding"
  "org.slf4j" % "slf4j-simple" % "2.0.9"
)
 
// ---------------------------------------------------------------------
// sbt-assembly — fat JAR
// ---------------------------------------------------------------------
 
// Nombre del JAR final
assembly / assemblyJarName := s"${name.value}-assembly-${version.value}.jar"
 
// Excluye Scala stdlib del fat JAR (ya viene con Spark)
assembly / assemblyOption ~= { _.withIncludeScala(false) }
 
// Estrategia de merge — desduplica conflictos típicos de assembly
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "MANIFEST.MF")            => MergeStrategy.discard
  case PathList("META-INF", "services", _*)           => MergeStrategy.concat
  case PathList("META-INF", _*)                       => MergeStrategy.discard
  case PathList("reference.conf")                     => MergeStrategy.concat
  case PathList("module-info.class")                  => MergeStrategy.discard
  case x if x.endsWith("/module-info.class")          => MergeStrategy.discard
  case _                                              => MergeStrategy.first
}