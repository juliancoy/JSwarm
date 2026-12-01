#!/bin/sh
set -eu

project=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
workspace=$(dirname -- "$project")
config=${LIFETECH_PEER_CONFIG:-"$HOME/.config/lifetech-launcher/peers.json"}
jobs=${LIFETECH_JOB_ROOT:-"$workspace/.runtime/launcher-jobs"}
unit_dir="$HOME/.config/systemd/user"
unit="$unit_dir/swarm-node.service"
image=organization-swarm-node:1
fingerprint=$(sha256sum "$project/Dockerfile.swarm-node" "$project/requirements-node.txt" "$project/ramtop/pyproject.toml" | sha256sum | cut -d ' ' -f 1)
installed=$(docker image inspect --format '{{index .Config.Labels "organization.node-runtime"}}' "$image" 2>/dev/null || true)
if [ "$installed" != "$fingerprint" ]; then "$project/build.sh"; fi
image_id=$(docker image inspect --format '{{.Id}}' "$image")
uid=$(id -u); gid=$(id -g); socket_gid=$(stat -c %g /var/run/docker.sock)
mkdir -p "$unit_dir" "$jobs"
temporary="$unit.tmp"
trap 'rm -f "$temporary"' EXIT
{
  printf '%s\n' '[Unit]' 'Description=Containerized enrolled swarm node' 'After=network-online.target docker.service' '' '[Service]' 'Type=simple'
  printf 'ExecStart=/usr/bin/docker run --rm --init --pull=never --name swarm-node --network host --user %s:%s --group-add %s --cap-drop ALL --security-opt no-new-privileges --read-only --tmpfs /tmp:rw,nosuid,nodev,size=128m ' "$uid" "$gid" "$socket_gid"
  printf '%s ' "--mount=type=bind,src=$workspace,dst=$workspace,readonly" "--mount=type=bind,src=$(dirname -- "$config"),dst=$(dirname -- "$config")" "--mount=type=bind,src=$jobs,dst=$jobs" '--mount=type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock' '--mount=type=bind,src=/etc/machine-id,dst=/etc/machine-id,readonly'
  printf '%s ' "--env=HOME=$HOME" "--env=LIFETECH_PEER_CONFIG=$config" "--env=LIFETECH_JOB_ROOT=$jobs" '--env=PYTHONUNBUFFERED=1' '--env=PYTHONDONTWRITEBYTECODE=1'
  printf '%s\n' "--entrypoint=python $image_id $project/scripts/launcher_peer_supervisor.py --prefix bmoremedtech-"
  printf '%s\n' 'ExecStop=/usr/bin/docker stop --time 30 swarm-node' 'TimeoutStopSec=45' 'Restart=on-failure' 'RestartSec=5' 'UMask=0077' '' '[Install]' 'WantedBy=default.target'
} > "$temporary"
chmod 600 "$temporary"
mv "$temporary" "$unit"
trap - EXIT
systemctl --user daemon-reload
docker rm --force swarm-node >/dev/null 2>&1 || true
systemctl --user enable --now swarm-node.service
systemctl --user is-active --quiet swarm-node.service
printf 'Containerized swarm node installed: %s\n' "$image_id"
