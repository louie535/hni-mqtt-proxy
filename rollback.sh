#!/bin/bash
set -euo pipefail
[[ $EUID == 0 ]] || exit 1
target=/etc/hni_gateway
[[ -f "$target/hni_bridge.py.pre-mqtt" ]]
exec 9>>"$target/data/rf.lock"
flock -x 9
systemctl stop hni_meshtastic.service hni_bridge.service
cp -p "$target/hni_bridge.py.pre-mqtt" "$target/hni_bridge.py"
rm -f "$target/mqtt_proxy.py"
systemctl start hni_bridge.service hni_meshtastic.service
flock -u 9
echo "Prior bidirectional local bridge restored; no histories or radio settings changed."
