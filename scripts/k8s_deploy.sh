#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-rabbitmq.yaml -f k8s/02-coordinator.yaml
kubectl -n emergency rollout status sts/rabbitmq deploy/coordinator --timeout=180s
kubectl apply -f k8s/03-storage.yaml
for s in 0 1 2; do kubectl -n emergency rollout status sts/shard$s --timeout=180s; done
kubectl apply -f k8s/04-request-service.yaml -f k8s/05-matching-service.yaml
kubectl -n emergency rollout status deploy/request-service deploy/matching-service --timeout=180s
kubectl -n emergency get pods -o wide
echo; echo "Expose the API with:  kubectl -n emergency port-forward svc/request-service 8080:80"
kubectl apply -f k8s/06-ui.yaml
kubectl -n emergency rollout status deploy/ui --timeout=180s
echo "Expose the UI with:   kubectl -n emergency port-forward svc/ui 3000:80"
