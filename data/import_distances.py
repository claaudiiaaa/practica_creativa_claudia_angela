#!/usr/bin/env python
"""
import_distances.py — Carga origin_dest_distances.jsonl en Cassandra.
 
Sustituye al script original `resources/import_distances.sh` que usaba
`mongoimport`. Lee el JSONL línea a línea y hace INSERTs preparados en
la tabla flights.origin_dest_distances.
 
Cómo lanzarlo (desde el host, con un contenedor Python efímero):
 
    docker run --rm --network practica_creativa_default \\
        -v $(pwd):/work \\
        python:3.11-slim sh -c \\
        "pip install --quiet cassandra-driver && \\
         python /work/data/import_distances.py /work/data/origin_dest_distances.jsonl"
 
Variables de entorno opcionales:
    CASSANDRA_HOSTS     coma-separada (default: cassandra)
    CASSANDRA_PORT      default: 9042
    CASSANDRA_KEYSPACE  default: flights
"""
 
import json
import os
import sys
 
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, ConsistencyLevel
 
 
CASSANDRA_HOSTS    = os.environ.get("CASSANDRA_HOSTS", "cassandra").split(",")
CASSANDRA_PORT     = int(os.environ.get("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "flights")
 
BATCH_SIZE = 100   # filas por batch (Cassandra recomienda < 5000 bytes/batch)
 
 
def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: import_distances.py <path_to_jsonl>", file=sys.stderr)
        sys.exit(1)
 
    jsonl_path = sys.argv[1]
    if not os.path.isfile(jsonl_path):
        print(f"ERROR: file not found: {jsonl_path}", file=sys.stderr)
        sys.exit(1)
 
    print(f"Connecting to Cassandra: {CASSANDRA_HOSTS}:{CASSANDRA_PORT}")
    cluster = Cluster(CASSANDRA_HOSTS, port=CASSANDRA_PORT)
    session = cluster.connect(CASSANDRA_KEYSPACE)
 
    # Trunca por idempotencia (el script se puede ejecutar varias veces)
    print(f"Truncating {CASSANDRA_KEYSPACE}.origin_dest_distances")
    session.execute(f"TRUNCATE {CASSANDRA_KEYSPACE}.origin_dest_distances")
 
    insert_stmt = session.prepare(
        "INSERT INTO origin_dest_distances (origin, dest, distance) "
        "VALUES (?, ?, ?)"
    )
 
    count = 0
    batch = BatchStatement(consistency_level=ConsistencyLevel.LOCAL_ONE)
 
    with open(jsonl_path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            batch.add(insert_stmt, (
                row["Origin"],
                row["Dest"],
                float(row["Distance"]),
            ))
            count += 1
            if count % BATCH_SIZE == 0:
                session.execute(batch)
                batch = BatchStatement(
                    consistency_level=ConsistencyLevel.LOCAL_ONE
                )
                if count % 1000 == 0:
                    print(f"  inserted {count} rows...")
 
    if len(batch) > 0:
        session.execute(batch)
 
    print(f"\nDone: inserted {count} rows into "
          f"{CASSANDRA_KEYSPACE}.origin_dest_distances")
 
    # Sanity check
    rs = session.execute(
        f"SELECT COUNT(*) AS n FROM {CASSANDRA_KEYSPACE}.origin_dest_distances"
    )
    n = rs.one().n
    print(f"Cassandra reports {n} rows in the table.")
 
    cluster.shutdown()
 
 
if __name__ == "__main__":
    main()