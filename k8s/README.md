# Manifiestos Kubernetes — LogiSense (migración Docker Compose → K3s + KEDA)

Esta carpeta contiene los manifiestos para desplegar LogiSense en un clúster
local K3s (k3d o minikube) con auto-scaling basado en eventos de Redis Streams
mediante KEDA.

## Requisitos previos

- Clúster K3s corriendo (ej. `k3d cluster create logisense-cluster`).
- `kubectl` configurado contra el clúster.
- KEDA instalado vía Helm:
  ```bash
  helm repo add kedacore https://kedacore.github.io/charts
  helm repo update
  helm install keda kedacore/keda --namespace keda --create-namespace
  ```
- Imágenes de Docker cargadas en el clúster (k3d):
  ```bash
  k3d image import logisense-agent-analyst:latest logisense-agent-evaluator:latest \
      logisense-fastapi-ingest:latest -c logisense-cluster
  ```

## Despliegue

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/postgres.yaml
kubectl apply -f k8s/ollama.yaml
kubectl apply -f k8s/fastapi-ingest.yaml
kubectl apply -f k8s/deployment-analyst.yaml
kubectl apply -f k8s/service-analyst.yaml
kubectl apply -f k8s/scaledobject-analyst.yaml
kubectl apply -f k8s/deployment-evaluator.yaml
kubectl apply -f k8s/scaledobject-evaluator.yaml
```

## Validación de auto-scaling (KEDA)

```bash
python scripts/test_keda_scaling.py
```

Nota: este entorno no tiene `k3d`/`kubectl`/`helm` instalados, por lo que los
manifiestos y el script se entregan listos para ejecutar en el clúster objetivo,
pero no se pudo ejecutar el clúster real desde esta máquina.
