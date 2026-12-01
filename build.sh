#!/bin/sh
set -eu
project=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
fingerprint=$(sha256sum "$project/Dockerfile.swarm-node" "$project/requirements-node.txt" "$project/ramtop/pyproject.toml" | sha256sum | cut -d ' ' -f 1)
exec docker build --pull=false --label "organization.node-runtime=$fingerprint" -f "$project/Dockerfile.swarm-node" -t organization-swarm-node:1 "$project" "$@"
