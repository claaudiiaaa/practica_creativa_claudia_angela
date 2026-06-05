# =====================================================================
#   docker/web/Dockerfile  — Flask + Flask-SocketIO + cliente Kafka/Cassandra
#
#   Imagen ligera de Python para servir el front de predicciones.
#   No usa eventlet/gevent porque SocketIO con async_mode='threading'
#   funciona out of the box; para producción se cambiaría a eventlet
#   y gunicorn -k eventlet.
# =====================================================================
FROM python:3.11-slim
 
# Evita prompts y minimiza el tamaño del cache de pip
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1
 
WORKDIR /app
 
# Instala dependencias primero — aprovecha el cache de capas
COPY requirements.txt /app/requirements.txt
RUN pip install --upgrade pip && pip install -r /app/requirements.txt
 
# Copia la aplicación
COPY predict_flask.py /app/predict_flask.py
COPY templates       /app/templates
COPY static          /app/static
 
EXPOSE 5000
 
# arranque directo; SocketIO con async_mode threading se inicia desde
# socketio.run() dentro del propio script
CMD ["python", "predict_flask.py"]