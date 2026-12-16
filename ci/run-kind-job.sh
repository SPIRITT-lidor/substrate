#!/bin/sh
set -eu
start=$(date +%s)
for _ in $(seq 1 45); do
  if docker info >/dev/null 2>&1; then break; fi
  sleep 2
done
docker version
echo "E2E_PHASE dind_ready seconds=$(($(date +%s)-start)) rc=0"
mkdir -p bin/gitlab-docker-tools _artifacts
cp "$(command -v docker)" bin/gitlab-docker-tools/
plugin=$(find /usr/local/libexec /usr/local/lib /usr/libexec /usr/lib -name docker-buildx -type f 2>/dev/null | head -1)
test -n "$plugin"
cp "$plugin" bin/gitlab-docker-tools/
start=$(date +%s)
worker_image='golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f'
docker pull "$worker_image"
echo "E2E_PHASE worker_pull seconds=$(($(date +%s)-start)) rc=0"
# Run beside dockerd so the stock loopback kind API and registry addresses work.
docker run --rm -i --privileged --network host \
  --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
  --mount "type=bind,src=$CI_PROJECT_DIR,dst=$CI_PROJECT_DIR" \
  -w "$CI_PROJECT_DIR" -e CI=true -e CI_JOB_TOKEN -e PLATFORM_SHA "$worker_image" bash ci/run-kind-lane.sh "$E2E_LANE"
