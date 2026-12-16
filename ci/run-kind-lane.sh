#!/usr/bin/env bash
set -Eeuo pipefail
lane=${1:?Supply stock or upgrade}
case "$lane" in stock|upgrade|platform|platform-forward) ;; *) exit 2 ;; esac
worker_deadline=$((SECONDS + 38 * 60))
phase() {
  local label=$1 start rc=0
  shift
  start=$(date +%s)
  printf 'E2E_PHASE_START %s at=%s\n' "$label" "$(date -u +%FT%TZ)"
  "$@" || rc=$?
  printf 'E2E_PHASE %s seconds=%s rc=%s\n' "$label" "$(($(date +%s)-start))" "$rc" | tee -a "$ARTIFACTS/phases.log"
  return "$rc"
}
export ARTIFACTS="$PWD/_artifacts"
test -e .git
export KUBECONFIG="$PWD/bin/gitlab-kubeconfig"
mkdir -p bin
trap 'rc=$?; if ((rc)); then kubectl --context kind-kind --request-timeout=10s get nodes,pods -A -o wide || true; fi' EXIT
# shellcheck disable=SC2016
phase tools bash -euc '
  install -m755 bin/gitlab-docker-tools/docker /usr/local/bin/docker
  install -Dm755 bin/gitlab-docker-tools/docker-buildx /usr/local/libexec/docker/cli-plugins/docker-buildx
  curl -fsSL --retry 3 --max-time 90 https://dl.k8s.io/release/v1.36.8/bin/linux/amd64/kubectl -o bin/kubectl
  curl -fsSL --retry 3 --max-time 30 https://dl.k8s.io/release/v1.36.8/bin/linux/amd64/kubectl.sha256 -o bin/kubectl.sha256
  printf "%s  bin/kubectl\n" "$(cat bin/kubectl.sha256)" | sha256sum -c -
  install -m755 bin/kubectl /usr/local/bin/kubectl
  go version; kubectl version --client; uname -a; nproc; free -m; df -h .; docker info --format "{{.Driver}} {{.CgroupVersion}} {{.KernelVersion}}"
  docker buildx version
'
# shellcheck disable=SC2016
phase nfs bash -euc '
  if ! grep -qw nfsd /proc/filesystems; then
    apt-get -o Acquire::Retries=2 -qq update
    apt-get -o Acquire::Retries=2 -qq install -y --no-install-recommends kmod jq
    modprobe nfs || true
    modprobe nfsd || true
  fi
  if ! grep -qw nfsd /proc/filesystems; then
    # Ask the runner kernel to resolve the filesystem in this container.
    probe=$(mktemp -d)
    if mount -t nfsd nfsd "$probe"; then umount "$probe"; fi
    rmdir "$probe"
  fi
  if [[ -r /proc/config.gz ]]; then zcat /proc/config.gz | grep -E "CONFIG_(NFSD|NFS_FS)[= ]" || true; fi
  if ! grep -qw nfsd /proc/filesystems; then
    echo "Stock CSI requires nfsd; not active after modprobe and a normal nfsd mount." >&2
    exit 1
  fi
  grep -E "nfs" /proc/filesystems
'
export IP_FAMILY=ipv4 E2E_ATENET_DATAPLANE=envoy ATE_ATENET_DATAPLANE=envoy
export ATE_CREDENTIAL_PROVIDER='{"name":"k8s.io"}' ATE_PREVIEW='' E2E_SANDBOX_CLASS=''
export ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/ate-e2e-router-client/sa/router-client
if [[ "$lane" == platform || "$lane" == platform-forward ]]; then
  # shellcheck source=ci/platform-slice.sh
  source ci/platform-slice.sh
  # TEST's gates (spiritt-platform gitlab-ci/p2-substrate-maintenance-release.sh).
  export ATE_PREVIEW=ExternalVolumes,PerTemplateSnapshotLocation
  printf '[registry."localhost:5001"]\n  http = true\n' > bin/gitlab-buildkitd.toml
  phase buildx docker buildx create --name substrate-e2e --use --driver docker-container --driver-opt network=host --buildkitd-config bin/gitlab-buildkitd.toml
  phase platform-fetch platform_fetch
  accept_rc=0
  if [[ "$lane" == platform ]]; then
    phase cluster hack/create-kind-cluster.sh
    phase control-plane go run ./cmd/ate-setup --kind deploy ate-system
    phase csi-nfs go run ./cmd/ate-setup --kind setup csi nfs
    phase demo-counter go run ./cmd/ate-setup --kind deploy demo counter
    phase accept-branch platform_accept fresh branch || accept_rc=$?
    platform_diagnostics branch
  else
    phase old-checkout git clone -q --depth 1 --branch v1.0.0-rc.1 https://github.com/agent-substrate/substrate.git /tmp/substrate-old
    test "$(git -C /tmp/substrate-old rev-parse HEAD)" = f86fde9dfb5424c8d16f613de80469bdbef06541
    phase cluster hack/create-kind-cluster.sh
    # shellcheck disable=SC2016
    phase install-old bash -euc 'new=$PWD; cd /tmp/substrate-old; "$new/.github/scripts/upgrade-e2e/install-old.sh" gvisor'
    phase csi-nfs-old bash -euc 'cd /tmp/substrate-old; go run ./cmd/ate-setup --kind setup csi nfs'
    # rc.1 names Kubernetes StorageClasses; its kind NFS class is csi-nfs-sc.
    export PLATFORM_ACCEPT_STORAGE_CLASS=csi-nfs-sc
    phase accept-rc1 platform_accept fresh rc1 || accept_rc=$?
    phase seed-rc1 platform_accept seed seed || accept_rc=$?
    platform_diagnostics rc1
    phase clear-image-cache clear_node_image_cache
    upgrade_rc=0
    phase upgrade-control-plane timeout 20m go run ./cmd/ate-setup --kind deploy ate-system || upgrade_rc=$?
    platform_diagnostics after-upgrade
    if ((upgrade_rc == 0)); then
      phase upgrade-csi-nfs go run ./cmd/ate-setup --kind setup csi nfs || upgrade_rc=$?
      phase upgrade-demo-counter go run ./cmd/ate-setup --kind deploy demo counter || upgrade_rc=$?
      # The new demo rolls the counter pool; an actor placed mid-roll is checkpointed
      # by the drain within its first second (pipeline 3206051019). Probe a settled pool.
      phase settle-counter-pool settle_counter_pool || upgrade_rc=$?
      phase carry-seed platform_accept carry carry || accept_rc=$?
      # Two images on the upgraded cluster: the rc.1-built counter (still in the
      # demo template) and the branch-built one, to separate image from cluster state.
      phase accept-upgraded-rc1-image platform_accept fresh upgraded-rc1img || accept_rc=$?
      platform_diagnostics upgraded-rc1img
      curl -fsS http://localhost:5001/v2/counter/tags/list || true
      branch_image=$(branch_counter_image) && echo "branch counter image $branch_image"
      phase accept-upgraded-branch-image env PLATFORM_ACCEPT_IMAGE="$branch_image" \
        bash -c 'source ci/platform-slice.sh; platform_accept fresh upgraded-branchimg' || accept_rc=$?
      platform_diagnostics upgraded-branchimg
    fi
    ((upgrade_rc == 0)) || accept_rc=$upgrade_rc
  fi
  exit "$accept_rc"
fi
if [[ "$lane" == stock ]]; then
  printf '[registry."localhost:5001"]\n  http = true\n' > bin/gitlab-buildkitd.toml
  phase buildx docker buildx create --name substrate-e2e --use --driver docker-container --driver-opt network=host --buildkitd-config bin/gitlab-buildkitd.toml
  export ATE_INSTALL_E2E_TUNING=true E2E_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP=e2e-egress-roots E2E_PARALLELISM=8
  export E2E_JUNIT_FILE="$ARTIFACTS/e2e-gvisor.xml"
  phase cluster hack/create-kind-cluster.sh
  phase control-plane go run ./cmd/ate-setup --kind deploy ate-system
  phase csi-nfs go run ./cmd/ate-setup --kind setup csi nfs
  phase demos bash -euc 'go run ./cmd/ate-setup --kind deploy demo counter; go run ./cmd/ate-setup --kind deploy demo egress'
  phase egress-tls hack/setup-e2e-egress-tls-kind.sh
  phase egress-ca-bundle hack/setup-e2e-egress-ca-bundle-kind.sh
  suite_rc=0
  phase suite hack/run-e2e-kind.sh -args --no-color --preview="$ATE_PREVIEW" || suite_rc=$?
else
  export ATE_RECORD_DIR="$PWD/ate-records" E2E_ATE_SETUP_CONFIG="$PWD/new.yaml" E2E_ALLOW_CONTROLLER_POOL_ROLL=1
  export E2E_JUNIT_FILE="$ARTIFACTS/e2e-upgrade-rc1-gvisor.xml"
  phase old-checkout git clone -q --depth 1 --branch v1.0.0-rc.1 https://github.com/agent-substrate/substrate.git /tmp/substrate-old
  test "$(git -C /tmp/substrate-old rev-parse HEAD)" = f86fde9dfb5424c8d16f613de80469bdbef06541
  phase cluster hack/create-kind-cluster.sh
  # shellcheck disable=SC2016
  phase install-old bash -euc 'new=$PWD; cd /tmp/substrate-old; "$new/.github/scripts/upgrade-e2e/install-old.sh" gvisor'
  suite_rc=0
  bash ci/capture-atelet.sh before
  (
    while sleep 90; do bash ci/capture-atelet.sh "$(date -u +%Y%m%dT%H%M%SZ)"; done
  ) &
  sampler=$!
  # Finish before the runner deadline so GitLab can upload diagnostics.
  suite_budget=$((worker_deadline - SECONDS))
  if ((suite_budget > 0)); then
    phase suite timeout --kill-after=10s "${suite_budget}s" .github/scripts/upgrade-e2e/run-suite.sh || suite_rc=$?
  else
    echo "No time remains for the upgrade suite" >&2
    suite_rc=124
  fi
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  bash ci/capture-atelet.sh after
fi
verify_rc=0
phase verify go -C tools/junittool run . verify -manifest "$ARTIFACTS/expected-junit.txt" || verify_rc=$?
phase report go -C tools/junittool run . report "$ARTIFACTS" || true
if ((suite_rc)); then exit "$suite_rc"; fi
exit "$verify_rc"
