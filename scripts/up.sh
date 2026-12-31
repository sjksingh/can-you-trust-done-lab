#!/usr/bin/env bash
# Starts the lab on a local kind cluster called wf-lab. Needs docker, kind and kubectl.
set -euo pipefail
cd "$(dirname "$0")/.."; K="kubectl --context kind-wf-lab"
kind get clusters | grep -qx wf-lab || kind create cluster --name wf-lab
$K apply --server-side -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.2.yaml
$K -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout=180s
mkdir -p manifests/config; cp app/* manifests/config/
$K apply --server-side -f manifests/00-namespace.yaml
$K kustomize local | $K apply --server-side --force-conflicts -f -
$K -n wf-lab wait --for=condition=Ready cluster/wf-data cluster/wf-state --timeout=600s
$K -n wf-lab rollout status deploy/runner --timeout=300s
