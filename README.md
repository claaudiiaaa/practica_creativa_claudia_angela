# Práctica Big Data — Parte II

**Predicción de Retraso de Vuelos**

**Claudia García** y **Ángela Díaz**

---

## Tabla de contenidos

- [Resumen del sistema](#resumen-del-sistema)
- [Requisitos previos](#requisitos-previos)
- [Estructura del repositorio](#estructura-del-repositorio)
- [PARTE A · Despliegue local con Docker Compose (5 puntos obligatorios)](#parte-a--despliegue-local-con-docker-compose-5-puntos-obligatorios)
- [PARTE B · Despliegue en Kubernetes local con minikube (3 puntos)](#parte-b--despliegue-en-kubernetes-local-con-minikube-3-puntos)
- [PARTE C · Airflow + MLflow para orquestación y tracking (1 punto)](#parte-c--airflow--mlflow-para-orquestación-y-tracking-1-punto)
- [PARTE D · Despliegue en Google Cloud (2 puntos)](#parte-d--despliegue-en-google-cloud-2-puntos)
- [PARTE E · Observabilidad con Prometheus + Grafana (1 punto)](#parte-e--observabilidad-con-prometheus--grafana-1-punto)
- [Apagar / Reanudar](#apagar--reanudar)
- [URLs de todas las interfaces](#urls-de-todas-las-interfaces)

---

## Resumen del sistema

El sistema predice si un vuelo va a sufrir retraso. Tiene dos fases:

1. **Batch (entrenamiento):** se cargan datos históricos en una tabla Apache Iceberg sobre MinIO (Data Lakehouse) y se entrena un modelo RandomForest con PySpark sobre el cluster Spark.
2. **Streaming (predicción):** un servidor Flask publica peticiones en Kafka, un job Spark Streaming aplica el modelo y guarda la predicción en Cassandra y en Kafka; la web la recibe por WebSocket en tiempo real.

```
Web (Flask + SocketIO) ──► Kafka ──► Spark Streaming ──► Cassandra
                                              │
                                              ▼ Modelos en MinIO (Iceberg)
                                              ▼ Resultado a Kafka
Web (WebSocket) ◄──────────────────────── consume Kafka
```

### Cambios sobre la práctica original

| Cambio | Por qué |
|---|---|
| MongoDB → **Cassandra** | Punto obligatorio 2 de la rúbrica |
| Almacenamiento local → **Iceberg / MinIO** (S3-compatible) | Punto obligatorio 1 (Data Lakehouse) |
| Polling cliente → **WebSockets** sobre Kafka | Punto obligatorio 3 |
| Todo dockerizado con docker-compose | Punto obligatorio 5 |

---

## Requisitos previos

A instalar en un equipo Ubuntu/Debian limpio:

```bash
# Docker + docker compose v2
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER       # cerrar sesión y volver a entrar
docker --version
docker compose version
```

Tras añadir el usuario al grupo `docker`, **cierra sesión y vuelve a entrar** (o reinicia) para que el cambio surta efecto.

Comprobación rápida de que Docker funciona sin sudo:

```bash
docker run --rm hello-world
```

Requisitos opcionales por parte:

- **PARTE B (Kubernetes):** `minikube` + `kubectl`
- **PARTE D (Google Cloud):** `gcloud` CLI + cuenta GCP con facturación
- **PARTE E (Observabilidad):** ninguno extra (todo va en Docker Compose)

Recursos recomendados de la máquina: **8 GB de RAM** y 20 GB de disco libres para levantar todo el escenario base. Para añadir GKE/VM Docker en GCloud no se necesita potencia local, todo corre en la nube.

---

## Estructura del repositorio

```
practica_creativa/
├── docker-compose.yml                # Pila completa (14 servicios)
├── cassandra_schema.cql              # Schema Cassandra (keyspace flights)
├── data/                             # Datos y scripts batch
│   ├── bootstrap_iceberg.py          # Carga JSON → tabla Iceberg
│   ├── train_spark_mllib_model.py    # Entrena el RandomForest
│   ├── train_with_mlflow.py          # Variante con tracking MLflow
│   ├── import_distances.py           # Carga distancias en Cassandra
│   ├── flight_prediction-assembly-0.2.jar  # Job streaming (Scala)
│   ├── simple_flight_delay_features.jsonl.bz2   # Dataset entrenamiento
│   └── origin_dest_distances.jsonl   # Distancias entre aeropuertos
├── docker/
│   ├── spark/                        # Imagen Spark + metrics.properties
│   ├── web/                          # Imagen Flask + templates
│   ├── mlflow/                       # Imagen MLflow server
│   ├── airflow/                      # Imagen Airflow + dags/
│   └── grafana/                      # Provisioning + dashboards
├── k8s/                              # Manifiestos para minikube
└── k8s-gke/                          # Manifiestos para GKE (GCloud)
```

---

## PARTE A · Despliegue local con Docker Compose (5 puntos obligatorios)

Esta es la parte principal y la única **obligatoria**. Cubre los cinco puntos de la rúbrica:

1. Datos de entrenamiento en Iceberg/MinIO
2. Distancias en Cassandra (sustituye a MongoDB)
3. Predicción a Kafka + Cassandra y web por WebSockets
4. Entrenamiento lee y guarda en el Lakehouse
5. Todo dockerizado con docker-compose

### A.1 Arrancar la pila

```bash
cd practica_creativa
docker compose up -d
```

La primera vez tarda ~5-10 min porque construye las imágenes propias (spark, web, mlflow, airflow). Espera a que termine y comprueba:

```bash
docker compose ps
```

Debe mostrar **14 servicios** arriba (cassandra, kafka, minio, spark-master, 2 workers, web, mlflow, airflow, kafka-exporter, cassandra-exporter, prometheus, grafana, y el job de inicialización `mlflow-bucket-init` en `Exited (0)`).

Los servicios marcados `(healthy)` confirman que están sanos: cassandra, kafka, minio, mlflow.

### A.2 Punto 1 — Cargar datos en Iceberg/MinIO

Crear el bucket `lakehouse` y cargar el dataset (~457.013 vuelos):

```bash
# Bucket
docker run --rm --network practica_creativa_default \
  --entrypoint /bin/sh minio/mc -c \
  "mc alias set local http://minio:9000 admin password123 && \
   mc mb -p local/lakehouse"

# Bootstrap (carga en Iceberg, en el cluster distribuido)
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client --total-executor-cores 4 --executor-cores 2 \
  --executor-memory 2G --driver-memory 1G \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.4.1 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  /opt/data/bootstrap_iceberg.py /opt/data/simple_flight_delay_features.jsonl.bz2
```

**Verificación:** debe terminar con `Inserted into Iceberg table: 457013 rows`. La tabla queda en `s3a://lakehouse/warehouse/flights/training_data/`. Se puede comprobar en la consola MinIO: <http://localhost:9001> (admin / password123).

### A.3 Punto 2 — Cassandra: schema y distancias

```bash
# Crear keyspace y tablas (flights.origin_dest_distances y flights.predictions)
docker exec -i cassandra cqlsh < cassandra_schema.cql

# Cargar las ~4696 rutas de aeropuertos
docker run --rm --network practica_creativa_default \
  -v $(pwd):/work \
  python:3.11-slim sh -c \
  "pip install --quiet cassandra-driver && \
   python /work/data/import_distances.py /work/data/origin_dest_distances.jsonl"
```

**Verificación:**

```bash
docker exec -it cassandra cqlsh -e "SELECT * FROM flights.origin_dest_distances LIMIT 5;"
```

Debe devolver 5 filas con `origin | dest | distance`.

### A.4 Punto 4 — Entrenar el modelo desde el Lakehouse

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client --total-executor-cores 4 --executor-cores 2 \
  --executor-memory 2G --driver-memory 2G \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.4.1 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  /opt/data/train_spark_mllib_model.py
```

**Verificación:**
- Imprime `Total training rows: 457013` y `Training-set accuracy = 0.5876`.
- En MinIO (<http://localhost:9001> → bucket `lakehouse/models/`) deben aparecer 7 artefactos: `arrival_bucketizer_2.0.bin`, 4 `string_indexer_model_*.bin`, `numeric_vector_assembler.bin`, `spark_random_forest_classifier.flight_delays.5.0.bin`.
- En Spark UI (<http://localhost:8080>) durante la ejecución se ve la app `train_spark_mllib_model` usando los 2 workers.

### A.5 Punto 3 — Predictor streaming (Kafka + WebSockets + Cassandra)

Crear los topics:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic flight-delay-ml-request --partitions 1 --replication-factor 1

docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic flight-delay-ml-response --partitions 1 --replication-factor 1
```

Lanzar el job de streaming en **una terminal aparte** (no termina, se queda escuchando):

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client --total-executor-cores 4 --executor-cores 2 \
  --executor-memory 2G --driver-memory 1G \
  --class es.upm.dit.ging.predictor.MakePrediction \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.kafka:kafka-clients:3.7.0 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  /opt/data/flight_prediction-assembly-0.2.jar
```

Debe llegar a `Model artifacts loaded.` y mostrar `Batch: 0` vacío.

### A.6 Prueba end-to-end

Abrir la web: <http://localhost:5000>

Rellenar el formulario (defaults: ATL → SFO) y pulsar **Submit**. En 1-3 s aparece la predicción debajo (`Delay class: ...`).

**Verificación adicional** — la predicción se guarda en Cassandra:

```bash
docker exec -it cassandra cqlsh -e \
  "SELECT uuid, prediction, carrier, origin, dest FROM flights.predictions LIMIT 5;"
```

---

## PARTE B · Despliegue en Kubernetes local con minikube (3 puntos)

> Sólo si quieres puntuar también este opcional. La PARTE A debe estar funcionando (o al menos las imágenes Docker construidas).


## si queremos empezar por k8s sin los cinco puntos. 

cd ~/practica_creativa

# 1) SOLO construir las imágenes (no las arranques)
docker compose build spark-master web
# Esto crea practica_creativa-spark:4.1.1 y practica_creativa-web:latest
# pero NO arranca contenedores

docker images | grep practica_creativa
# Debes ver las dos imágenes

# 2) Ya puedes ir directamente al PASO B del README (minikube)

### B.1 Requisitos si tienes una cuenta con accesos

```bash
# minikube y kubectl
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube-linux-amd64 /usr/local/bin/minikube
sudo snap install kubectl --classic   # o gcloud components install kubectl
```


### B.1 Requisitos con cuenta de estudiantes en laboratorio

> En máquinas de laboratorio sin permisos de `sudo`, instala todo en tu home (`~/bin/`). Si tienes sudo y prefieres instalar en `/usr/local/bin/`, usa la versión comentada al final.

```bash
# 1) Crear carpeta para binarios de usuario
mkdir -p ~/bin

# 2) Descargar minikube
curl -L https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64 \
  -o ~/bin/minikube
chmod +x ~/bin/minikube

# 3) Descargar kubectl
curl -LO "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
chmod +x kubectl
mv kubectl ~/bin/

# 4) Añadir ~/bin al PATH (de esta sesión y futuras)
export PATH="$HOME/bin:$PATH"
echo 'export PATH="$HOME/bin:$PATH"' >> ~/.bashrc

# 5) Verificar
minikube version
kubectl version --client
```

Salida esperada: versión de minikube y de kubectl.

> Alternativa con sudo (no funciona en máquinas del laboratorio):
> ```bash
> curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
> sudo install minikube-linux-amd64 /usr/local/bin/minikube
> sudo snap install kubectl --classic
> ```

### B.2 Arrancar el cluster

> **Importante en máquinas de laboratorio con home en NFS:** minikube no puede usar `~/.minikube` por incompatibilidad con NFS (file locking). Hay que moverlo a `/tmp`:

```bash
export MINIKUBE_HOME=/tmp/$USER-minikube
```

Esa variable se pierde al cerrar la terminal. Para no tener que repetirla:

```bash
echo 'export MINIKUBE_HOME=/tmp/'$USER'-minikube' >> ~/.bashrc
```

Arrancar:

```bash
minikube start --driver=docker --memory=6144 --cpus=4
kubectl get nodes        # nodo Ready
```

### B.3 Cargar las imágenes propias en minikube

Las imágenes construidas por docker-compose viven en el Docker del host pero minikube no las ve. Hay que pasarlas:

```bash
docker save practica_creativa-spark:4.1.1 -o /tmp/spark.tar
docker save practica_creativa-web:latest  -o /tmp/web.tar
minikube image load /tmp/spark.tar
minikube image load /tmp/web.tar
minikube image ls | grep practica       # deben aparecer las dos
```

### B.4 Aplicar manifiestos

```bash
cd practica_creativa

# Servicios base
kubectl apply -f k8s/00-base.yaml
kubectl apply -f k8s/01-cassandra.yaml
kubectl apply -f k8s/02-minio.yaml
kubectl apply -f k8s/03-kafka.yaml
kubectl wait --for=condition=Ready pod -l app=cassandra -n practica --timeout=300s
kubectl wait --for=condition=Ready pod -l app=minio     -n practica --timeout=180s
kubectl wait --for=condition=Ready pod -l app=kafka     -n practica --timeout=300s

# Spark y web
kubectl apply -f k8s/04-spark.yaml
kubectl wait --for=condition=Ready pod -l app=spark-master -n practica --timeout=180s
kubectl wait --for=condition=Ready pod -l app=spark-worker -n practica --timeout=180s
kubectl apply -f k8s/05-web.yaml
```

### B.5 Poblar el PVC con datos

```bash
kubectl apply -f k8s/data-loader.yaml
kubectl wait --for=condition=Ready pod/data-loader -n practica --timeout=60s
kubectl cp data/. practica/data-loader:/opt/data
```

### B.6 Jobs de inicialización

```bash
kubectl apply -f k8s/jobs.yaml

# Seguimiento de los 4 jobs
kubectl wait --for=condition=Complete job/import-distances -n practica --timeout=180s
kubectl logs -n practica -l job-name=bootstrap-iceberg -f --prefix --tail=20
# Ctrl+C cuando vea "Bootstrap completed successfully."

kubectl logs -n practica -l job-name=train-model -f --prefix --tail=20
# Ctrl+C cuando vea "Training-set accuracy = 0.5876"
```

### B.7 Predictor streaming

```bash
kubectl apply -f k8s/06-predictor.yaml
kubectl logs -n practica -l app=predictor -f --tail=30
# Ctrl+C cuando vea "Model artifacts loaded." y "Batch: 0"
```

### B.8 Abrir la web

minikube no expone NodePort en localhost directo. En una **terminal nueva** (recuerda exportar `MINIKUBE_HOME`):

```bash
export MINIKUBE_HOME=/tmp/$USER-minikube
minikube service web -n practica --url
```

Devuelve algo como `http://192.168.49.2:31668`. Ábrelo en el navegador y haz Submit.

**Verificación:**

```bash
kubectl get pods -n practica       # todos Running o Completed
kubectl exec -n practica cassandra-0 -- cqlsh -e \
  "SELECT uuid, prediction, origin, dest FROM flights.predictions LIMIT 5;"
```

---

## PARTE C · Airflow + MLflow para orquestación y tracking (1 punto)

Esta parte **ya está incluida en el `docker-compose.yml`** (servicios `airflow`, `mlflow`, `mlflow-bucket-init`). No requiere instalación extra.

### C.1 Sacar la contraseña del admin de Airflow

```bash
docker exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Devuelve algo tipo `KChstNCBqYEbFYMm`. Anótala (cuidado al copiar: no incluyas el prompt que viene pegado).

- Usuario: `admin`
- Contraseña: la que te devuelva el comando

### C.2 Abrir las UIs

- Airflow: <http://localhost:8081>
- MLflow:  <http://localhost:5500>

### C.3 Disparar el DAG de entrenamiento

En la UI de Airflow:

1. Localizar el DAG `train_flight_delay_model`.
2. Activar el toggle (sale del estado Paused).
3. Pulsar ▶ Trigger DAG.

El DAG lanza `docker exec spark-master spark-submit` con el script `train_with_mlflow.py`, que loguea a MLflow.

### C.4 Verificar

En MLflow UI (<http://localhost:5500>):

- Experimento **`flight-delay`** → run **`train_random_forest`**.
- Debe mostrar:
  - **Parameters:** `algorithm=RandomForestClassifier`, `training_rows=457013`, etc.
  - **Metrics:** `training_accuracy ≈ 0.587`.
  - **Tags:** `triggered_by=airflow`.

---

## PARTE D · Despliegue en Google Cloud (2 puntos)

Dos puntos opcionales separados:
1. **GKE** — Kubernetes en GCloud
2. **VM Docker** — docker-compose en una VM de Compute Engine

### D.1 Instalar gcloud (si no se tiene)

```bash
cd ~
curl -O https://dl.google.com/dl/cloudsdk/channels/rapid/downloads/google-cloud-cli-linux-x86_64.tar.gz
tar -xf google-cloud-cli-linux-x86_64.tar.gz
./google-cloud-sdk/install.sh --quiet --path-update true
source ~/google-cloud-sdk/path.bash.inc

gcloud components install kubectl gke-gcloud-auth-plugin --quiet
gcloud auth login
```

### D.2 Variables (SIEMPRE primero en cada terminal nueva)

```bash
export PROJECT_ID="practica-creativa-ibdn-495708"  # cambiar al propio
export REGION="europe-west1"
export CLUSTER="practica-creativa"
export REPO="practica-creativa"
export AR="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}"
gcloud config set project "$PROJECT_ID"
```

### D.7 Reanudar desde un equipo nuevo (infraestructura ya creada)

Si la infraestructura GCloud (cluster GKE, VM Docker, imágenes en Artifact Registry) ya está creada en sesiones anteriores, **no es necesario repetir los pasos D.3 a D.6** (crear cluster, subir imágenes, etc.). Basta con conectarse y comprobar.

#### Para GKE — solo conectar y verificar

```bash
# Variables (siempre primero)
export PROJECT_ID="practica-creativa-ibdn-495708"
export REGION="europe-west1"
export CLUSTER="practica-creativa"
gcloud config set project "$PROJECT_ID"

# Estado del cluster
gcloud container clusters list
```

Si `NUM_NODES` es 0, hay que reanudarlo:

```bash
gcloud container clusters resize "$CLUSTER" --region="$REGION" --num-nodes=1 --quiet
# Tarda 3-5 minutos. Cuando termine, los pods empiezan a programarse solos.
```

Si `NUM_NODES` ya es 1 o más, está listo. Conectar `kubectl`:

```bash
gcloud container clusters get-credentials "$CLUSTER" --region="$REGION"
kubectl get pods -n practica
kubectl get svc -n practica       # buscar EXTERNAL-IP del servicio "web"
```

Abrir la web en `http://<EXTERNAL-IP del svc web>:5000`. Si tras reanudar algún pod queda en `CrashLoopBackOff`, suele bastar con:

```bash
kubectl rollout restart deployment/predictor -n practica
kubectl rollout restart deployment/web -n practica
```

#### Para VM Docker — arrancar y comprobar

```bash
# Arrancar la VM (parada)
gcloud compute instances start practica-docker --zone=europe-west1-b

# Obtener IP externa (cambia cada vez que se reinicia)
VM_IP=$(gcloud compute instances describe practica-docker --zone=europe-west1-b \
  --format='value(networkInterfaces[0].accessConfigs[0].natIP)')
echo "Web: http://$VM_IP:5000"

# Esperar 1 min y comprobar contenedores
sleep 60
gcloud compute ssh practica-docker --zone=europe-west1-b --command="
sudo docker ps --format 'table {{.Names}}\t{{.Status}}'
"
```

Si falta algún contenedor (o todos), levantar el escenario:

```bash
gcloud compute ssh practica-docker --zone=europe-west1-b --command="
cd ~/practica_creativa && sudo docker compose up -d
"
```

El job de streaming `MakePrediction` **no sobrevive** al reinicio de la VM. Si la web responde pero la predicción se queda procesando, hay que relanzarlo:

```bash
gcloud compute ssh practica-docker --zone=europe-west1-b --command="
sudo docker exec -d spark-master /opt/spark/bin/spark-submit \\
  --master spark://spark-master:7077 \\
  --deploy-mode client --total-executor-cores 4 --executor-cores 2 \\
  --executor-memory 2G --driver-memory 1G \\
  --class es.upm.dit.ging.predictor.MakePrediction \\
  --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.kafka:kafka-clients:3.7.0 \\
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \\
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \\
  --conf spark.hadoop.fs.s3a.access.key=admin \\
  --conf spark.hadoop.fs.s3a.secret.key=password123 \\
  --conf spark.hadoop.fs.s3a.path.style.access=true \\
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \\
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \\
  /opt/data/flight_prediction-assembly-0.2.jar
"

# Esperar 90 s y verificar
sleep 90
gcloud compute ssh practica-docker --zone=europe-west1-b --command="
sudo docker exec spark-master bash -c 'ps aux | grep MakePrediction | grep -v grep | head -1'
"
```

Cuando el `ps` devuelva una línea con `java ... MakePrediction`, ya está listo. Abrir `http://$VM_IP:5000` y hacer Submit.

#### Apagar al terminar (para no consumir crédito)

```bash
gcloud container clusters resize practica-creativa --region=europe-west1 --num-nodes=0 --quiet
gcloud compute instances stop practica-docker --zone=europe-west1-b
```




## PARTE E · Observabilidad con Prometheus + Grafana (1 punto)

**Ya está incluida en el `docker-compose.yml`** (servicios `prometheus`, `grafana`, `kafka-exporter`, `cassandra-exporter`).

### E.1 Abrir las UIs

- Prometheus: <http://localhost:9090>
  - Estado de los targets: <http://localhost:9090/targets>
- Grafana: <http://localhost:3000>
  - Usuario: `admin` — Contraseña: `admin` (te pedirá cambiarla, puedes saltar con "Skip")

### E.2 Ver el dashboard

En Grafana:
1. Menú lateral → **Dashboards**
2. Carpeta **Practica** → **Practica Big Data — Vision General**

Muestra 7 paneles con métricas en tiempo real de Kafka, MinIO, Cassandra y los Spark workers.

### E.3 Generar datos para que el dashboard cobre vida

Hacer una predicción end-to-end (Submit en la web) y observar Grafana: se ven picos en Kafka (mensajes por topic) y en Cassandra (writes/s).

---

## Apagar / Reanudar

### Local (Docker Compose)

```bash
# Parar todo conservando datos
docker compose stop

# Reanudar
docker compose start

# Borrar todo INCLUIDO los datos
docker compose down -v
```

> Tras un `start`, los servicios arrancan pero el job de streaming `MakePrediction` **no**, porque se lanzó con `docker exec`. Hay que volver a lanzarlo (sección A.5).

### Kubernetes minikube

```bash
# Parar el cluster
export MINIKUBE_HOME=/tmp/$USER-minikube
minikube stop

# Reanudar
minikube start
kubectl get pods -n practica       # los pods vuelven solos
```

### Google Cloud

**Apagar al final del día** (para no consumir crédito):

```bash
# Reducir GKE a 0 nodos
gcloud container clusters resize practica-creativa \
  --region=europe-west1 --num-nodes=0 --quiet

# Parar la VM Docker
gcloud compute instances stop practica-docker --zone=europe-west1-b
```

**Reanudar al día siguiente:**

```bash
# Variables primero
export PROJECT_ID="practica-creativa-ibdn-495708"
export REGION="europe-west1"
gcloud config set project "$PROJECT_ID"

# GKE
gcloud container clusters resize practica-creativa --region="$REGION" --num-nodes=1 --quiet
gcloud container clusters get-credentials practica-creativa --region="$REGION"

# VM Docker
gcloud compute instances start practica-docker --zone=europe-west1-b
VM_IP=$(gcloud compute instances describe practica-docker --zone=europe-west1-b \
  --format='value(networkInterfaces[0].accessConfigs[0].natIP)')
echo "VM_IP=$VM_IP"
```

---

## URLs de todas las interfaces

### Local (Docker Compose)

| Servicio | URL | Credenciales |
|---|---|---|
| **Web — predicción** | <http://localhost:5000> | — |
| Spark Master UI | <http://localhost:8080> | — |
| MinIO Console | <http://localhost:9001> | admin / password123 |
| MLflow | <http://localhost:5500> | — |
| Airflow | <http://localhost:8081> | admin / `docker exec airflow cat /opt/airflow/standalone_admin_password.txt` |
| Prometheus | <http://localhost:9090> | — |
| Grafana | <http://localhost:3000> | admin / admin |

### Kubernetes minikube

```bash
export MINIKUBE_HOME=/tmp/$USER-minikube
minikube service web -n practica --url       # web (puerto 5000 en NodePort)
```

### Google Cloud

Tras el despliegue, obtener las EXTERNAL-IP de los LoadBalancers:

```bash
kubectl get svc -n practica
# web → http://EXTERNAL-IP:5000
# spark-master-ui → http://EXTERNAL-IP:8080
# minio-console   → http://EXTERNAL-IP:9001
```

Para la VM Docker:

```bash
gcloud compute instances describe practica-docker --zone=europe-west1-b \
  --format='value(networkInterfaces[0].accessConfigs[0].natIP)'
# Web en http://IP:5000
```

---

## Resumen de evaluación

| Punto | Tipo | Estado |
|---|---|---|
| 1. Datos en Iceberg/MinIO | Obligatorio | ✓ |
| 2. Distancias en Cassandra | Obligatorio | ✓ |
| 3. Predicción a Kafka + WebSockets | Obligatorio | ✓ |
| 4. Train lee/guarda en Lakehouse | Obligatorio | ✓ |
| 5. Todo dockerizado | Obligatorio | ✓ |
| K8S local (minikube) | 3 puntos opcionales | ✓ |
| Airflow + MLflow | 1 punto opcional | ✓ |
| GCloud (GKE) | Opcional | ✓ |
| GCloud (VM Docker) | 1 punto opcional | ✓ |
| Observabilidad (Prometheus + Grafana) | 1 punto opcional | ✓ |

---

**Autoras:** Claudia García y Ángela Díaz · GISD 2026 · ETSIT UPM
