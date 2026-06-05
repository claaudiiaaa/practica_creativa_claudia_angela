"""
Servidor web Flask para la práctica GISD 2026 — Parte II.
 
Cambios respecto a Parte I:
  - MongoDB → Cassandra para leer distancias y persistir peticiones.
  - Polling → WebSockets (Flask-SocketIO).
  - El servidor consume del topic Kafka `flight-delay-ml-response` en un
    hilo de fondo y reenvía cada predicción al cliente correcto vía
    Socket.IO emitiendo a una "room" identificada por el UUID de la
    petición.
 
Rutas mantenidas para Parte II (las que dependían de ElasticSearch /
MongoDB en el original quedan fuera de este fichero):
  - GET  /                                     → home
  - GET  /flights/delays/predict_kafka         → formulario WebSocket
  - POST /flights/delays/predict/classify_realtime → publica en Kafka
 
Variables de entorno esperadas:
  - KAFKA_BOOTSTRAP        (default: kafka:9092)
  - KAFKA_REQUEST_TOPIC    (default: flight-delay-ml-request)
  - KAFKA_RESPONSE_TOPIC   (default: flight-delay-ml-response)
  - CASSANDRA_HOSTS        (default: cassandra)  — coma-separada
  - CASSANDRA_PORT         (default: 9042)
  - CASSANDRA_KEYSPACE     (default: flights)
 
Para ejecutar:
    python predict_flask.py
o con eventlet en producción:
    gunicorn -k eventlet -w 1 predict_flask:app
"""
 
from __future__ import annotations
 
import datetime
import json
import os
import threading
import uuid
 
from flask import Flask, jsonify, render_template, request
from flask_socketio import SocketIO, emit, join_room
 
import iso8601
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
 
from kafka import KafkaConsumer, KafkaProducer
 
# ============================================================
#   Configuración
# ============================================================
KAFKA_BOOTSTRAP        = os.environ.get("KAFKA_BOOTSTRAP",        "kafka:9092")
KAFKA_REQUEST_TOPIC    = os.environ.get("KAFKA_REQUEST_TOPIC",    "flight-delay-ml-request")
KAFKA_RESPONSE_TOPIC   = os.environ.get("KAFKA_RESPONSE_TOPIC",   "flight-delay-ml-response")
CASSANDRA_HOSTS        = os.environ.get("CASSANDRA_HOSTS",        "cassandra").split(",")
CASSANDRA_PORT         = int(os.environ.get("CASSANDRA_PORT",     "9042"))
CASSANDRA_KEYSPACE     = os.environ.get("CASSANDRA_KEYSPACE",     "flights")
 
# ============================================================
#   App & SocketIO
# ============================================================
app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("FLASK_SECRET", "change-me-in-prod")
 
# async_mode='threading' funciona out of the box; para producción usar
# eventlet o gevent y arrancar con gunicorn.
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")
 
# ============================================================
#   Cassandra session (singleton, con reintentos en arranque)
# ============================================================
import time

def _connect_cassandra(max_attempts: int = 30, delay_s: int = 2):
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            cluster = Cluster(
                contact_points=CASSANDRA_HOSTS,
                port=CASSANDRA_PORT,
                load_balancing_policy=DCAwareRoundRobinPolicy(),
                protocol_version=5,
            )
            session = cluster.connect(CASSANDRA_KEYSPACE)
            print(f"[cassandra] connected on attempt {attempt}")
            return cluster, session
        except Exception as e:
            last_err = e
            print(f"[cassandra] attempt {attempt}/{max_attempts} failed: {e}")
            time.sleep(delay_s)
    raise RuntimeError(f"Could not connect to Cassandra after "
                       f"{max_attempts} attempts: {last_err}")

_cluster, cassandra = _connect_cassandra()
 
_distance_stmt = cassandra.prepare(
    "SELECT distance FROM origin_dest_distances WHERE origin = ? AND dest = ?"
)
 
 
def get_flight_distance(origin: str, dest: str) -> float:
    """Lee la distancia origen-destino de Cassandra."""
    row = cassandra.execute(_distance_stmt, (origin, dest)).one()
    if row is None:
        raise ValueError(f"No distance recorded for {origin}-{dest}")
    return float(row.distance)
 
 
# ============================================================
#   Kafka producer (peticiones de predicción)
# ============================================================
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BOOTSTRAP],
    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
    api_version_auto_timeout_ms=10000,
)
 
 
# ============================================================
#   Helpers
# ============================================================
def get_regression_date_args(iso_date: str) -> dict:
    dt = iso8601.parse_date(iso_date)
    return {
        "DayOfYear":  dt.timetuple().tm_yday,
        "DayOfMonth": dt.day,
        "DayOfWeek":  dt.weekday(),
    }
 
 
def now_isoformat() -> str:
    return datetime.datetime.utcnow().isoformat()
 
 
# ============================================================
#   Rutas HTTP
# ============================================================
@app.route("/")
def index():
    return render_template(
        "flight_delays_predict_kafka.html",
        form_config=[
            {"field": "DepDelay",   "label": "Departure Delay", "value": 5},
            {"field": "Carrier",                                 "value": "AA"},
            {"field": "FlightDate", "label": "Date",            "value": "2016-12-25"},
            {"field": "Origin",                                  "value": "ATL"},
            {"field": "Dest",       "label": "Destination",     "value": "SFO"},
            {"field": "FlightNum",  "label": "Flight Number",   "value": "1519"},
        ],
    )
 
 
@app.route("/flights/delays/predict_kafka")
def flight_delays_page_kafka():
    return index()
 
 
@app.route("/flights/delays/predict/classify_realtime", methods=["POST"])
def classify_flight_delays_realtime():
    """
    Recoge los campos del formulario, completa los derivados (Distance,
    DayOfWeek/Year/Month, Timestamp, UUID) y publica una petición de
    predicción en Kafka. Devuelve el UUID al cliente para que se suscriba
    al canal SocketIO correspondiente.
    """
    api_field_type_map = {
        "DepDelay":   float,
        "Carrier":    str,
        "FlightDate": str,
        "Dest":       str,
        "FlightNum":  str,
        "Origin":     str,
    }
 
    api_form_values = {
        name: request.form.get(name, type=cast)
        for name, cast in api_field_type_map.items()
    }
 
    # Validación mínima
    missing = [k for k, v in api_form_values.items() if v in (None, "")]
    if missing:
        return jsonify({"status": "ERROR", "missing_fields": missing}), 400
 
    prediction_features = dict(api_form_values)
 
    # Distancia desde Cassandra
    try:
        prediction_features["Distance"] = get_flight_distance(
            api_form_values["Origin"], api_form_values["Dest"]
        )
    except ValueError as exc:
        return jsonify({"status": "ERROR", "message": str(exc)}), 404
 
    # Derivar fechas
    prediction_features.update(
        get_regression_date_args(api_form_values["FlightDate"])
    )
 
    # Metadatos de petición
    prediction_features["Timestamp"] = now_isoformat()
    prediction_features["UUID"]      = str(uuid.uuid4())
 
    # Publica en Kafka. La key es el UUID para preservar el orden y
    # facilitar el routing por partición.
    producer.send(
        KAFKA_REQUEST_TOPIC,
        key=prediction_features["UUID"],
        value=prediction_features,
    )
    producer.flush()
 
    return jsonify({"status": "OK", "id": prediction_features["UUID"]})
 
 
# ============================================================
#   SocketIO
# ============================================================
@socketio.on("connect")
def on_connect():
    print(f"[ws] client connected: {request.sid}")
 
 
@socketio.on("subscribe")
def on_subscribe(payload):
    """
    El cliente, después de POSTear /classify_realtime, llama:
        socket.emit('subscribe', {'uuid': '<uuid devuelto>'})
    Esto le mete en una "room" cuyo nombre es el UUID. Cuando llegue la
    predicción de Kafka emitiremos a esa room sólo.
    """
    request_uuid = (payload or {}).get("uuid")
    if not request_uuid:
        return
    join_room(request_uuid)
    emit("subscribed", {"uuid": request_uuid})
 
 
# ============================================================
#   Background thread: Kafka consumer → SocketIO emit
# ============================================================
def _kafka_consumer_loop() -> None:
    """Consume del topic de respuestas y reenvía cada predicción al
    cliente correcto vía Socket.IO."""
    consumer = KafkaConsumer(
        KAFKA_RESPONSE_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        group_id="flask-web-consumer",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: b.decode("utf-8") if b else None,
    )
    print(f"[kafka] subscribed to {KAFKA_RESPONSE_TOPIC}")
 
    for msg in consumer:
        prediction = msg.value
        request_uuid = prediction.get("UUID") or msg.key
        if not request_uuid:
            print(f"[kafka] skipping message without UUID: {prediction}")
            continue
 
        print(f"[kafka] prediction received for {request_uuid}: "
              f"{prediction.get('Prediction')}")
        # Emitimos sólo a la room cuyo nombre coincide con el UUID
        socketio.emit("prediction", prediction, to=request_uuid)
 
 
def start_background_consumer() -> None:
    t = threading.Thread(target=_kafka_consumer_loop, daemon=True,
                         name="kafka-response-consumer")
    t.start()
 
 
# ============================================================
#   Entry point
# ============================================================
if __name__ == "__main__":
    start_background_consumer()
    socketio.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("FLASK_PORT", "5000")),
        debug=False,
        allow_unsafe_werkzeug=True,
    )