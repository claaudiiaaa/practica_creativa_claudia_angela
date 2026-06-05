#!/usr/bin/env bash
# =====================================================================
#   k8s/load-data.sh — Copia data/ del host al PVC `data-pvc` de K8s
# =====================================================================
#
# Lanza un Pod auxiliar que monta el PVC, copia tus datasets/scripts
# al PVC con `kubectl cp`, y luego se elimina solo. Usar ANTES de los
# Jobs de bootstrap/train, y antes de desplegar el predictor.
#
# Uso:
#   chmod +x k8s/load-data.sh
#   ./k8s/load-data.sh
# =====================================================================
 
set -euo pipefail
 
NAMESPACE="${NAMESPACE:-practica}"
LOCAL_DATA_DIR="${LOCAL_DATA_DIR:-./data}"
 
if [[ ! -d "$LOCAL_DATA_DIR" ]]; then
  echo "ERROR: directorio $LOCAL_DATA_DIR no existe" >&2
  exit 1
fi
 
cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: data-loader
  namespace: ${NAMESPACE}
  labels: { app: data-loader }
spec:
  restartPolicy: Never
  containers:
    - name: pause
      image: busybox:1.36
      command: ["sleep", "3600"]
      volumeMounts:
        - name: data
          mountPath: /opt/data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data-pvc
EOF
 
echo "Esperando a que data-loader esté Ready..."
kubectl wait --for=condition=Ready pod/data-loader -n "${NAMESPACE}" --timeout=60s
 
echo "Copiando $LOCAL_DATA_DIR/. → data-loader:/opt/data"
kubectl cp "$LOCAL_DATA_DIR/." "${NAMESPACE}/data-loader:/opt/data"
 
echo "Listado del PVC tras la copia:"
kubectl exec -n "${NAMESPACE}" data-loader -- ls -lh /opt/data/
 
echo "Borrando data-loader..."
kubectl delete pod data-loader -n "${NAMESPACE}" --grace-period=0 --force >/dev/null 2>&1 || true
 
echo "Listo."