#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
[[ $EUID == 0 ]] || { echo "Run with sudo"; exit 1; }
target=/etc/hni_gateway
user=$(cat "$target/service-user")
group=$(id -gn "$user")
home=$(getent passwd "$user" | cut -d: -f6)
backup="$target/hni_bridge.py.pre-mqtt"
[[ -f "$target/hni_bridge.py" ]] || { echo "Existing HNI bridge required"; exit 1; }
[[ ! -e "$backup" && ! -e "$target/mqtt_proxy.py" ]] || { echo "MQTT upgrade or backup already exists; refusing to overwrite"; exit 1; }
echo "d091a075d7cc24a5dc492a5955dbed1510b2fffb9097f666b3f455deb64593ee  $target/hni_bridge.py" | sha256sum -c -
systemctl is-active --quiet hni_bridge.service
python="$(dirname "$(readlink -f $home/.local/bin/meshtastic)")/python"
if ! sudo -u "$user" "$python" -c 'from paho.mqtt.client import CallbackAPIVersion' 2>/dev/null; then
    pipx="$(command -v pipx)"
    sudo -u "$user" -H "$pipx" inject meshtastic 'paho-mqtt>=2,<3'
fi
# Validate installed API and protobuf schemas before interrupting services.
sudo -u "$user" "$python" - <<'PY'
import inspect
from meshtastic.mesh_interface import MeshInterface
from meshtastic.protobuf import mqtt_pb2, mesh_pb2
from paho.mqtt.client import CallbackAPIVersion
assert "meshtastic.mqttclientproxymessage" in inspect.getsource(MeshInterface._handleFromRadio), "Installed API lacks MQTT proxy events"
assert hasattr(MeshInterface, "sendMqttClientProxyMessage") or hasattr(MeshInterface, "_sendToRadio"), "MQTT proxy send unavailable"
assert "mqttClientProxyMessage" in mesh_pb2.ToRadio.DESCRIPTOR.fields_by_name
assert "payload_variant" in mesh_pb2.MqttClientProxyMessage.DESCRIPTOR.oneofs_by_name
assert "payload_variant" in mesh_pb2.MeshPacket.DESCRIPTOR.oneofs_by_name
assert {"packet","channel_id","gateway_id"} <= set(mqtt_pb2.ServiceEnvelope.DESCRIPTOR.fields_by_name)
print("Meshtastic MQTT proxy API and Paho dependency verified.")
PY
/usr/bin/python3 -m py_compile hni_bridge.py mqtt_proxy.py
cp -p "$target/hni_bridge.py" "$backup"
exec 9>>"$target/data/rf.lock"
flock -x 9
recover() {
    echo "Upgrade failed; restoring original bridge"
    flock -x 9
    systemctl stop hni_bridge.service || true
    cp -p "$backup" "$target/hni_bridge.py"
    rm -f "$target/mqtt_proxy.py"
    systemctl start hni_bridge.service hni_meshtastic.service || true
    flock -u 9 || true
}
trap 'recover' ERR
systemctl stop hni_meshtastic.service hni_bridge.service
install -o root -g "$group" -m 640 hni_bridge.py mqtt_proxy.py "$target/"
systemctl start hni_bridge.service
ready=false
for i in $(seq 1 30); do
    if sudo -u "$user" /usr/bin/python3 "$target/hni_bridge.py" --ping 2>/dev/null; then ready=true; break; fi
    sleep 2
done
[[ $ready == true ]]
systemctl start hni_meshtastic.service
systemctl is-active --quiet hni_meshtastic.service
trap - ERR
flock -u 9
echo "MQTT add-on installed. Check hni_bridge.service journal for broker connection and subscription."
