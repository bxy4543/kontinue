#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

files() {
  git ls-files -co --exclude-standard -z -- "$1"
}

case "${1:-}" in
  write)
    files '*.go' | xargs -0 goimports -w
    files '*.sh' | xargs -0 shfmt -w
    files '*.py' | xargs -0 ruff check --fix
    files '*.py' | xargs -0 ruff format
    ;;
  check)
    changes=$(files '*.go' | xargs -0 goimports -l)
    if [[ -n "$changes" ]]; then
      printf 'Run make fmt to format\n%s\n' "$changes" >&2
      exit 1
    fi
    files '*.sh' | xargs -0 shfmt -d
    files '*.sh' | xargs -0 shellcheck
    files '*.py' | xargs -0 ruff check
    files '*.py' | xargs -0 ruff format --check
    ;;
  *)
    echo "usage: $0 write|check" >&2
    exit 2
    ;;
esac
