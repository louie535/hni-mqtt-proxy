# HNI MQTT client proxy for the installed bidirectional gateway
Install path: /etc/hni_gateway.
Requires the installed hni_bridge addon. No new USB reader or systemd service.
The existing hni_bridge.service now proxies the radio's native MQTT messages
through the Pi using Paho MQTT (installed into the existing Meshtastic pipx venv).

The radio configuration supplies broker address, credentials, TLS, root,
and configured-channel uplink/downlink settings. No changes are written to the radio.
With the supplied configuration, only <root>/2/e/<channel>/+ is subscribed,
and encrypted configured-channel broadcast envelopes are published. Primary/public,
direct messages, other channels, retained messages and map reporting are
excluded by this add-on even if their radio settings are enabled.
It requires a full-size private-channel PSK (16 or 32 bytes) and MQTT payload encryption.
No key, password, decoded message or payload is printed by the proxy.
Payload encryption does not authenticate a public broker, conceal metadata
or provide TLS; TLS is honored as configured by the radio.
The MeshCore bridge retains all existing exclusions and deduplication.
Your alerts can still be uplinked to the configured MQTT channel as ordinary radio broadcasts,
but the chat bridge does not send the gateway's own alerts across MeshCore again.

Install:
  sudo bash install.sh
The installer checks the existing bridge checksum, dependencies and installed
Meshtastic API field definitions. It briefly pauses local Meshtastic sends and
restarts only the Meshtastic bridge/sender. All other services, histories,
data, config and enable flags are retained. Package install needs internet.

Verify:
  sudo journalctl -u hni_bridge.service -f
Expected:
  MQTT proxy starting: mqtt.meshtastic.org:1883 configured channel only; root <root>/2/e/<channel>/
  MQTT broker connected: mqtt.meshtastic.org:1883
  MQTT subscribed: <root>/2/e/<channel>/+
Send a normal channel message from another local Meshtastic node, then from a
remote node using the same root, channel key and broker. Look for MQTT
uplink and downlink submitted logs, and confirm on your receiving radios.
A submitted log does not confirm broker delivery or RF reception.
The public broker and Meshtastic firmware can limit downlink propagation.
The bridge bounds its queue, drops stale/excess packets and avoids retrying
ambiguous submissions, to protect local alert operation and avoid duplicates.
MQTT disconnects are retried in the background without disturbing serial TX.
Rollback:
  sudo bash rollback.sh
Restores the pre-MQTT bidirectional bridge. The pipx dependency can remain.
Offline tests:
  PYTHONPATH=/etc/hni_gateway python3 test_offline.py
No real MQTT broker or Meshtastic serial radio was available for offline tests.

## Prerequisites
Install and verify https://github.com/louie535/hni-bridge first. Use the same
service account and configured channel. Configure BLOCK_NAMES in the gateway
local configuration with the short and long names of both gateway radios.
Run installer/rollback with sudo; use sudo for enable flags if needed.

Set MQTT broker address, username/password, root, encryption, TLS,
proxy-to-client and channel uplink/downlink on the Meshtastic radio first.
Use TLS for broker credentials whenever supported. Public broker credentials
are not bundled; configure them on-device if required. MQTT starts when the
upgraded listener starts, even when chat bridging is in preview.
