#!/bin/sh
# Generates internal/proto from the protocol definitions in orcher-io/protos.
#
#   scripts/protos.sh <a checkout of orcher-io/protos>
#
# Needs protoc and protoc-gen-go
# (go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12).
set -eu
protos=${1:?the path of a checkout of orcher-io/protos}
module=github.com/orcher-io/sdk-go
cd "$(dirname "$0")/.."
protoc -I "$protos/proto" --go_out=. --go_opt=module=$module \
  --go_opt=Mkernel.proto=$module/internal/proto/kernel \
  --go_opt=Mhost.proto=$module/internal/proto/host \
  --go_opt=Mclient.proto=$module/internal/proto/client \
  kernel.proto host.proto client.proto
