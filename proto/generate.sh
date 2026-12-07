#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
protoc -I . --go_out=heliospb --go_opt=paths=source_relative --go-grpc_out=heliospb --go-grpc_opt=paths=source_relative helios.proto
