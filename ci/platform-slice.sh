#!/usr/bin/env bash
# Platform slice for the kind lane (#5572): spiritt-platform's Substrate client
# at PLATFORM_SHA, run from this worker against ate-api through a port-forward.
# Sourced by run-kind-lane.sh; uses its phase() and ARTIFACTS.

PLATFORM_SHA=${PLATFORM_SHA:-f2c1df7ee03de37b6e9484edb13811cc5308b604}
PLATFORM_PROJECT=${PLATFORM_PROJECT:-spiritt/tenants/spiritt/spiritt-platform}
PLATFORM_DIR=/tmp/spiritt-platform
UV_VERSION=0.12.22

platform_fetch() {
  # The job token reads spiritt-platform through its inbound allowlist; never written to disk.
  : "${CI_JOB_TOKEN:?CI_JOB_TOKEN reads $PLATFORM_PROJECT}"
  rm -rf "$PLATFORM_DIR"
  git init -q "$PLATFORM_DIR"
  git -C "$PLATFORM_DIR" sparse-checkout set --no-cone /spiritt_platform/ /packages/spiritt-worker/
  git -C "$PLATFORM_DIR" -c "http.extraHeader=Authorization: Basic $(printf 'gitlab-ci-token:%s' "$CI_JOB_TOKEN" | base64 -w0)" \
    fetch -q --depth 1 --filter=blob:none "https://gitlab.com/$PLATFORM_PROJECT.git" "$PLATFORM_SHA"
  git -C "$PLATFORM_DIR" -c "http.extraHeader=Authorization: Basic $(printf 'gitlab-ci-token:%s' "$CI_JOB_TOKEN" | base64 -w0)" \
    checkout -q FETCH_HEAD
  test "$(git -C "$PLATFORM_DIR" rev-parse HEAD)" = "$PLATFORM_SHA"
  curl -fsSL --retry 3 "https://github.com/astral-sh/uv/releases/download/$UV_VERSION/uv-x86_64-unknown-linux-gnu.tar.gz" |
    tar -xz -C /usr/local/bin --strip-components=1
  uv venv -q --python 3.12 /tmp/platform-venv
  VIRTUAL_ENV=/tmp/platform-venv uv pip install -q -r "$PLATFORM_DIR/spiritt_platform/requirements.txt"
  PYTHONPATH="$PLATFORM_DIR" /tmp/platform-venv/bin/python -c \
    'import spiritt_platform.substrate.ate_client, spiritt_platform.integrations.functions; print("platform client import ok")'
}

platform_port_forward() {
  pkill -f 'port-forward -n ate-system svc/api' 2>/dev/null || true
  kubectl --context kind-kind get svc -n ate-system api -o wide
  kubectl --context kind-kind port-forward -n ate-system svc/api 18443:443 >"$ARTIFACTS/port-forward.log" 2>&1 &
  for _ in $(seq 1 30); do
    if (exec 3<>/dev/tcp/127.0.0.1/18443) 2>/dev/null; then return 0; fi
    sleep 1
  done
  echo "ate-api port-forward did not open" >&2
  return 1
}

platform_identity() {
  # Stub for the substrate-service Control proxy: like the proxy, the client holds
  # Substrate's global owner. The kind install's default owner is ate-system/ate-client.
  kubectl --context kind-kind -n ate-system get serviceaccount ate-client >/dev/null 2>&1 ||
    kubectl --context kind-kind -n ate-system create serviceaccount ate-client
}

platform_accept() {
  local mode=$1 label=$2
  platform_port_forward
  platform_identity
  env PYTHONPATH="$PLATFORM_DIR" ARTIFACTS="$ARTIFACTS" \
    SUBSTRATE_KUBECONFIG="$KUBECONFIG" \
    SUBSTRATE_WORKSPACES_API_ADDRESS=127.0.0.1:18443 \
    SUBSTRATE_WORKSPACES_API_SERVER_NAME=api.ate-system.svc \
    SUBSTRATE_WORKSPACES_API_SERVICE_ACCOUNT=ate-system/ate-client \
    /tmp/platform-venv/bin/python ci/platform_accept.py "$mode" "$label"
}

platform_diagnostics() {
  local out="$ARTIFACTS/diag/${1:?label}"
  mkdir -p "$out"
  local k=(kubectl --context kind-kind --request-timeout=10s)
  timeout 20 "${k[@]}" get nodes,pods -A -o wide >"$out/pods.txt" 2>&1 || true
  timeout 20 "${k[@]}" get events -A --sort-by=.lastTimestamp >"$out/events.txt" 2>&1 || true
  for app in atelet ate-api-server ate-controller; do
    timeout 20 "${k[@]}" -n ate-system logs -l "app=$app" --all-containers --prefix --timestamps --tail=300 \
      --ignore-errors >"$out/$app.log" 2>&1 || true
    timeout 20 "${k[@]}" -n ate-system logs -l "app=$app" --all-containers --prefix --timestamps --tail=150 \
      --ignore-errors --previous >"$out/$app.previous.log" 2>&1 || true
  done
  timeout 20 "${k[@]}" get workers.ate.dev,workerpools.ate.dev -A -o wide >"$out/workers.txt" 2>&1 || true
  if [[ $1 == upgraded-* ]]; then
    local pod
    for pod in $("${k[@]}" -n ate-demo-counter get pods -o name); do
      timeout 20 "${k[@]}" -n ate-demo-counter logs "$pod" --all-containers --prefix --timestamps --tail=300 \
        >"$out/worker-${pod#pod/}.log" 2>&1 || true
    done
  fi
  for node in $(docker ps --filter label=io.x-k8s.kind.cluster=kind --format '{{.Names}}'); do
    docker exec "$node" sh -c 'ls -la /var/lib/ate /var/lib/ate/image-cache* 2>&1; cat /var/lib/ate/image-cache*/layout* 2>&1' \
      >"$out/node-$node-ate.txt" 2>&1 || true
  done
}

clear_node_image_cache() {
  # Forward step 5 of test-cutover.md: clear only the node image pull cache (layout 2 -> 3).
  for node in $(docker ps --filter label=io.x-k8s.kind.cluster=kind --format '{{.Names}}'); do
    docker exec "$node" sh -c 'for d in /var/lib/ate/image-cache*; do [ -d "$d" ] && find "$d" -mindepth 1 -delete; done; ls -la /var/lib/ate' || true
  done
}

settle_counter_pool() {
  local k=(kubectl --context kind-kind -n ate-demo-counter)
  "${k[@]}" rollout status deployment/counter --timeout=10m
  for _ in $(seq 1 60); do
    if [[ -z $("${k[@]}" get pods -o jsonpath='{range .items[?(@.metadata.deletionTimestamp)]}{.metadata.name}{"\n"}{end}') ]]; then
      "${k[@]}" get pods -o wide
      return 0
    fi
    sleep 5
  done
  echo "counter pool still has terminating pods" >&2
  return 1
}

branch_counter_image() {
  # ko pushed this checkout's counter as :latest during "deploy demo counter".
  local digest
  digest=$(curl -fsS -o /dev/null -D - \
    -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json' \
    http://localhost:5001/v2/counter/manifests/latest | tr -d '\r' | awk -F': ' 'tolower($1)=="docker-content-digest"{print $2}')
  [[ $digest == sha256:* ]] && echo "localhost:5001/counter@$digest"
}
