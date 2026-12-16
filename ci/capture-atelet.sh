#!/usr/bin/env bash
set -eu

snapshot="$ARTIFACTS/atelet/${1:?Supply a snapshot name}"
mkdir -p "$snapshot"
kube=(kubectl --context kind-kind --namespace ate-system --request-timeout=6s)

# The runner can stop the suite before the upstream rollout timeout, so take
# bounded snapshots while it runs as well as after it exits.
collect() {
  local output=$1
  shift
  timeout 10s "${kube[@]}" "$@" >"$snapshot/$output" 2>&1 || true
}
collect daemonset.yaml get daemonset -l app=atelet -o yaml
collect daemonset.txt describe daemonset -l app=atelet
collect pods.txt describe pods -l app=atelet
collect events.txt get events --field-selector involvedObject.kind=Pod --sort-by=.metadata.creationTimestamp
collect logs.txt logs -l app=atelet --all-containers --prefix --timestamps --tail=150 --ignore-errors
collect previous-logs.txt logs -l app=atelet --all-containers --prefix --timestamps --tail=150 --ignore-errors --previous
