#!/usr/bin/env bash
# All images are built from the repo root via scripts/build_images.sh [minikube|kind].
set -euo pipefail
cd "$(dirname "$0")/.."
declare -A IMG=( [coordinator]=coordinator [storage]=storage [request_service]=request-service [matching_service]=matching-service )
for d in "${!IMG[@]}"; do docker build -q -f "$d/Dockerfile" -t "emergency/${IMG[$d]}:1.0" .; done
case "${1:-}" in
  minikube) for i in "${IMG[@]}"; do minikube image load "emergency/$i:1.0"; done ;;
  kind)     for i in "${IMG[@]}"; do kind load docker-image "emergency/$i:1.0"; done ;;
esac
docker build -q -f ui/Dockerfile -t emergency/ui:1.0 .
case "${1:-}" in
  minikube) minikube image load emergency/ui:1.0 ;;
  kind)     kind load docker-image emergency/ui:1.0 ;;
esac
echo "images built"
