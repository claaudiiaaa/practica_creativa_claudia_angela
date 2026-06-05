-- =====================================================================
--   Schema Cassandra — Práctica GISD 2026 Parte II
--   Sustituye al schema de MongoDB (collections agile_data_science.*)
-- =====================================================================
 
CREATE KEYSPACE IF NOT EXISTS flights
  WITH replication = {'class':'SimpleStrategy','replication_factor':1};
 
USE flights;
 
-- ---------------------------------------------------------------------
-- Distancias entre aeropuertos.
-- Sustituye a la colección origin_dest_distances de MongoDB.
-- Lookup principal: por (origin, dest) → distance.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS origin_dest_distances (
  origin   text,
  dest     text,
  distance double,
  PRIMARY KEY (origin, dest)
);
 
-- ---------------------------------------------------------------------
-- Predicciones del job de Spark Streaming.
-- Sustituye a la colección flight_delay_ml_response de MongoDB.
-- Acceso por UUID (cada petición tiene uno único).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS predictions (
  uuid       text,
  flightdate date,
  carrier    text,
  origin     text,
  dest       text,
  flightnum  text,
  depdelay   double,
  distance   double,
  timestamp  timestamp,
  prediction double,
  PRIMARY KEY (uuid)
);