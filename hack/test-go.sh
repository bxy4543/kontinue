#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CGO_ENABLED=1

if [[ "$(uname -s)" != Linux ]]; then
  exec go test -race "$@" ./...
fi

# The real ktd changes /root ownership and switches to UID 1000 on Linux.
# Run the cross-language test as container root in a disposable filesystem.
packages=$(go list ./... | grep -v '/internal/e2e$')
readarray -t targets <<<"$packages"
go test -race "$@" "${targets[@]}"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
go test -race -c -o "$stage/pipeline.test" ./internal/e2e
cp bin/ktd bin/kontinue-arena-helper "$stage/"
network=()
if [[ -n "${KONTINUE_TEST_POSTGRES:-}" || -n "${KONTINUE_TEST_REDIS:-}" ]]; then
  network+=(--network host -e KONTINUE_TEST_POSTGRES -e KONTINUE_TEST_REDIS)
fi
docker run --rm -e KONTINUE_ISOLATED_GUEST_TEST=1 "${network[@]}" -v "$stage:/repo/bin:ro" -w /repo/internal/e2e \
  ubuntu:24.04 /repo/bin/pipeline.test -test.timeout=10m
