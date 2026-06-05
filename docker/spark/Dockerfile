# =====================================================================
#   docker/spark/Dockerfile
#
#   Imagen base: apache/spark 4.1.1 con Scala 2.13 y Java 17.
#   Añadimos NumPy y Pandas porque PySpark MLlib los necesita pero
#   la imagen oficial de Apache no los incluye.
#
#   Deliberadamente NO instalamos cassandra-driver ni kafka-python aquí:
#     - Spark no los necesita (los conectores van por --packages JAR)
#     - cassandra-driver tiene miles de archivos pequeños y dispara
#       un bug de WSL2 + buildkit que hace que el build tarde 1 hora
#       en exportar capas. Esos paquetes irán al Dockerfile de Flask.
# =====================================================================
FROM apache/spark:4.1.1-scala2.13-java17-python3-ubuntu
 
USER root
 
# Notas:
#   - No usamos --break-system-packages porque el pip de esta imagen
#     es anterior a pip 23 y no conoce ese flag. Su Python tampoco
#     enforce PEP 668, así que podemos instalar al system Python sin
#     más historias.
#   - Actualizamos pip antes de instalar paquetes porque el pip que
#     trae la imagen base es muy viejo y a veces falla resolviendo
#     wheels recientes de numpy/pandas.
RUN python3 -m pip install --no-cache-dir --upgrade pip && \
    python3 -m pip install --no-cache-dir \
        numpy \
        pandas
 
# Volvemos al usuario por defecto del contenedor Spark
USER spark