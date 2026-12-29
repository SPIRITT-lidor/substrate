#!/usr/bin/env bash
set -Eeuo pipefail
lane=${1:?Supply stock or upgrade}
case "$lane" in stock|upgrade) ;; *) exit 2 ;; esac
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
# #7788 sandbox: the Linux netns unit tests need root with CAP_SYS_ADMIN, which this job has.
# shellcheck disable=SC2016
if [[ -n "${E2E_NETNS:-}" ]]; then
phase netns-unit bash -uc '
  id; grep CapEff /proc/self/status; (unshare -n true && echo "unshare -n works") || echo "unshare -n fails"
  go test -count=1 -v ./internal/ateworker/actornet/ ./internal/ateworker/selfsuspend/ ./cmd/ateworker-gvisor/ > "$ARTIFACTS/netns-unit.log" 2>&1; echo "go test rc=$?"
  grep -E "^(ok|FAIL)[[:space:]]" "$ARTIFACTS/netns-unit.log"
  grep -E -- "--- FAIL" "$ARTIFACTS/netns-unit.log" | head -60
  grep -E -- "--- (PASS|FAIL|SKIP): TestControl" "$ARTIFACTS/netns-unit.log"
  echo "pass=$(grep -c -- "--- PASS" "$ARTIFACTS/netns-unit.log") fail=$(grep -c -- "--- FAIL" "$ARTIFACTS/netns-unit.log") skip=$(grep -c -- "--- SKIP" "$ARTIFACTS/netns-unit.log")"
  true
'
fi
# #7788 sandbox: stop after the netns unit tests when asked.
if [[ -e ci/NETNS_ONLY ]]; then exit 0; fi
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
if [[ "$lane" == stock ]]; then
  printf '[registry."localhost:5001"]\n  http = true\n' > bin/gitlab-buildkitd.toml
  phase buildx docker buildx create --name substrate-e2e --use --driver docker-container --driver-opt network=host --buildkitd-config bin/gitlab-buildkitd.toml
  export ATE_INSTALL_E2E_TUNING=true E2E_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP=e2e-egress-roots E2E_PARALLELISM=8
  export E2E_JUNIT_FILE="$ARTIFACTS/e2e-gvisor.xml"
  phase cluster hack/create-kind-cluster.sh
  # #7788 sandbox, item 3: the restore gets -allow-connected-on-save too (start has it).
  if [[ "${E2E_JOB:-}" == flag-* ]]; then
    perl -0pi -e 's/("restore": \{\s*"globalFlags": \[\s*"--cpu-num-from-quota")/$1, "-allow-connected-on-save"/' cmd/ateworker-gvisor/kodata/internal_flags.json
    cat cmd/ateworker-gvisor/kodata/internal_flags.json
    grep -c allow-connected-on-save cmd/ateworker-gvisor/kodata/internal_flags.json | grep -qx 2
  fi
  phase control-plane go run ./cmd/ate-setup --kind deploy ate-system
  phase csi-nfs go run ./cmd/ate-setup --kind setup csi nfs
  phase demos bash -euc 'go run ./cmd/ate-setup --kind deploy demo counter; go run ./cmd/ate-setup --kind deploy demo egress'
  phase egress-tls hack/setup-e2e-egress-tls-kind.sh
  phase egress-ca-bundle hack/setup-e2e-egress-ca-bundle-kind.sh
  # #7788 sandbox, item 4: components from the tree without the self-suspend patch.
  if [[ "${E2E_JOB:-}" == skew-* ]]; then
    base=5cdcafc5
    git config --global --add safe.directory "*"
    git cat-file -e "$base^{commit}" 2>/dev/null || git fetch -q --depth 100 origin
    git worktree add -q /tmp/base "$base"
    git -C /tmp/base log --oneline -1
    export E2E_SKEW="${E2E_JOB#skew-}"
    case "$E2E_JOB" in
      skew-old-atelet|skew-old-worker-atelet) phase skew-atelet bash -euc 'cd /tmp/base && go run ./cmd/ate-setup --kind deploy atelet' ;;
    esac
    case "$E2E_JOB" in
      skew-old-ateapi) phase skew-ateapi bash -euc 'cd /tmp/base && go run ./cmd/ate-setup --kind deploy apiserver' ;;
    esac
    case "$E2E_JOB" in
      skew-old-worker|skew-old-worker-atelet)
        # The suite builds the worker image (ko://) from this tree: put the unpatched worker here.
        git checkout "$base" -- cmd/ateworker-gvisor internal/ateworker internal/wakeupprobe
        git diff --name-only --diff-filter=A "$base" HEAD -- cmd/ateworker-gvisor internal/ateworker internal/wakeupprobe | xargs -r git rm -q -f
        git status --short | head -40 ;;
    esac
    kubectl --context kind-kind -n ate-system rollout status deploy/ate-api-server --timeout=5m || true
    kubectl --context kind-kind -n ate-system rollout status ds/atelet --timeout=5m || true
    kubectl --context kind-kind -n ate-system get pods -o wide
  fi
  suite_rc=0
  # #7788 sandbox: E2E_JOB picks the tests of this matrix job.
  case "${E2E_JOB:-}" in
    golden-async) run='^TestUnreadGoldenAsync$' ;;
    golden-sync) run='^TestUnreadGoldenSync$' ;;
    cold-sync) run='^TestUnreadColdSync$' ;;
    cold-async) run='^TestUnreadColdAsync$' ;;
    evict-sync) run='^TestSelfSuspendAndEviction$/^sigterm-during-sync-self-suspend$'; export E2E_REPEAT=10 ;;
    evict-at-sigterm) run='^TestSelfSuspendAndEviction$/^actor-self-suspends-at-sigterm$'; export E2E_REPEAT=10 ;;
    evict-before-call) run='^TestSelfSuspendAndEviction$/^sigterm-before-the-worker-call$'; export E2E_REPEAT=10 ;;
    flag-cold-async) run='^TestUnreadColdAsync$'; export E2E_REPEAT=5 ;;
    flag-golden-async) run='^TestUnreadGoldenAsync$'; export E2E_REPEAT=5 ;;
    skew-*) run='^TestSkew$' ;;
    relisten) run='^TestUnreadRelisten$' ;;
    keepaccept) run='^TestUnreadRelisten$/^keepaccept$' ;;
    *) run='TestSelfSuspendAndEviction|TestStaleGuardWithADelayedWorkerCall' ;;
  esac
  echo "E2E_JOB=${E2E_JOB:-} run=$run E2E_REPEAT=${E2E_REPEAT:-}"
  phase suite hack/run-e2e-kind.sh ./internal/e2e/suites/selfsuspend/... -v -timeout 30m -run "$run" -args --no-color --preview="$ATE_PREVIEW" || suite_rc=$?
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
