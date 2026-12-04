#!/usr/bin/env bash
# Run with a virtual environment active and the Go binary directory on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
go install golang.org/x/tools/cmd/goimports@v0.53.0
go install honnef.co/go/tools/cmd/staticcheck@v0.8.2
go install mvdan.cc/sh/v3/cmd/shfmt@v3.15.0
rustup component add rustfmt clippy
python3 -m pip install ruff==0.17.6 shellcheck-py==0.11.0.1 PyYAML==6.0.4
npm --prefix sdk/typescript ci
