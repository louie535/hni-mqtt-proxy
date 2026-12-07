"""Single-channel Meshtastic MQTT client proxy, owned by the existing USB listener."""
import fcntl
import queue
import threading
import time
from collections import OrderedDict

import config
from shared_utils import log

MAX_INBOX = 32
MAX_SEEN = 2048
SEEN_AGE = 600
MAX_PAYLOAD = 450
BROADCAST = 0xffffffff
TOPIC_EVENT = "meshtastic.mqttclientproxymessage"

def valid_topic(topic, prefix):
    return (isinstance(topic, str) and topic.startswith(prefix) and
            bool(topic[len(prefix):]) and "/" not in topic[len(prefix):] and
            not any(c in topic for c in "#+"))

def packet_identity(env, channel, own_num=None):
    """Validate opaque, encrypted configured-channel broadcast envelopes without decrypting them."""
    if env.channel_id != channel or not env.HasField("packet"):
        return None
    packet = env.packet
    sender = getattr(packet, "from")
    if not sender or not packet.id or packet.to != BROADCAST:
        return None
    if own_num is not None and (sender == own_num or env.gateway_id.lower() == f"!{own_num:08x}"):
        return None
    if packet.WhichOneof("payload_variant") != "encrypted" or not packet.encrypted:
        return None
    return (sender, packet.id)

class MqttProxy:
    def __init__(self, radio, pub):
        from meshtastic.protobuf import mqtt_pb2
        import paho.mqtt.client as mqtt
        self.mqtt = mqtt
        self.mqtt_pb2 = mqtt_pb2
        self.radio = radio
        self.pub = pub
        settings = radio.localNode.moduleConfig.mqtt
        ch = radio.localNode.channels[config.CHANNEL].settings
        if not settings.enabled or not settings.proxy_to_client_enabled:
            raise ValueError("MQTT proxy not enabled on node")
        if not settings.encryption_enabled or len(ch.psk) not in (16, 32):
            raise ValueError("Configured channel must use a private 16/32-byte key and MQTT encryption")
        if ch.name != config.CHANNEL_NAME:
            raise ValueError("Configured channel name mismatch")
        if not (ch.uplink_enabled or ch.downlink_enabled):
            raise ValueError("Configured channel MQTT uplink/downlink disabled")
        root = settings.root.strip("/") or "msh"
        if any(c in root for c in "+#"):
            raise ValueError("Invalid MQTT root")
        self.channel = ch.name
        self.prefix = f"{root}/2/e/{ch.name}/"
        self.uplink = ch.uplink_enabled
        self.downlink = ch.downlink_enabled
        self.own_num = radio.localNode.nodeNum
        if not isinstance(self.own_num, int) or self.own_num <= 0:
            raise ValueError("Radio identity unavailable")
        host = settings.address or "mqtt.meshtastic.org"
        port = 8883 if settings.tls_enabled else 1883
        if ":" in host:
            host, port_str = host.rsplit(":", 1)
            port = int(port_str)
        if not host or not (1 <= port <= 65535):
            raise ValueError("Invalid MQTT endpoint")
        self.host, self.port = host, port
        self.ready = threading.Event()
        self.stopped = threading.Event()
        self.inbox = queue.Queue(MAX_INBOX)
        self.seen = OrderedDict()
        self.seen_lock = threading.Lock()
        self.guard_file = None
        self.guard_until = 0.0
        self.subscribed = False
        self.started = False
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id=f"hni-proxy-{self.own_num:08x}",
                                  protocol=mqtt.MQTTv311, clean_session=True)
        self.client.reconnect_delay_set(min_delay=2, max_delay=60)
        self.client.max_queued_messages_set(32)
        self.client.max_inflight_messages_set(8)
        user = settings.username
        password = settings.password
        if user:
            self.client.username_pw_set(user, password)
        if settings.tls_enabled:
            self.client.tls_set()
        self.client.on_connect = self.on_connect
        self.client.on_connect_fail = self.on_connect_fail
        self.client.on_disconnect = self.on_disconnect
        self.client.on_subscribe = self.on_subscribe
        self.client.on_message = self.on_message

    def start(self):
        self.pub.subscribe(self.on_radio, TOPIC_EVENT)
        self.subscribed = True
        self.client.connect_async(self.host, self.port, keepalive=60)
        result = self.client.loop_start()
        if result != self.mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError("MQTT network loop failed")
        self.started = True
        log(f"MQTT proxy starting: {self.host}:{self.port} configured channel only; root {self.prefix}")

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f"MQTT broker rejected connection: {reason_code}")
            return
        log(f"MQTT broker connected: {self.host}:{self.port}")
        if self.downlink:
            result, _mid = client.subscribe(self.prefix+"+", qos=0)
            if result != self.mqtt.MQTT_ERR_SUCCESS:
                log("MQTT channel subscription request failed")
                return
        else:
            self.ready.set()

    def on_subscribe(self, client, userdata, mid, reason_codes, properties):
        if not reason_codes or any(code.is_failure for code in reason_codes):
            log("MQTT broker denied channel subscription")
            return
        self.ready.set()
        log(f"MQTT subscribed: {self.prefix}+")

    def on_connect_fail(self, client, userdata):
        self.ready.clear()
        log("MQTT connection unavailable; retrying in background")

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.ready.clear()
        if not self.stopped.is_set():
            log(f"MQTT disconnected: {reason_code}; reconnecting in background")

    def decode(self, data, reject_own=False):
        if not data or len(data) > MAX_PAYLOAD:
            return None
        try:
            env = self.mqtt_pb2.ServiceEnvelope()
            env.ParseFromString(data)
            return packet_identity(env, self.channel, self.own_num if reject_own else None)
        except Exception:
            return None

    def on_radio(self, proxymessage, interface):
        # Called on the Meshtastic pubsub thread, never opens a second serial port.
        if interface is not self.radio or self.stopped.is_set() or not self.uplink or not self.ready.is_set():
            return
        try:
            if not valid_topic(proxymessage.topic, self.prefix) or proxymessage.retained:
                return
            if proxymessage.WhichOneof("payload_variant") != "data":
                return
            data = bytes(proxymessage.data)
            ident = self.decode(data)
            if not ident:
                return
            now = time.monotonic()
            with self.seen_lock:
                self.prune_seen(now)
                if ident in self.seen:
                    return
                self.seen[ident] = now
            result = self.client.publish(proxymessage.topic, data, qos=0, retain=False)
            if result.rc == self.mqtt.MQTT_ERR_SUCCESS:
                log(f"MQTT uplink submitted: {proxymessage.topic}")
            else:
                log("MQTT uplink not accepted; not retried")
        except Exception as exc:
            log(f"MQTT uplink error: {type(exc).__name__}")

    def prune_seen(self, now):
        while self.seen and (len(self.seen) >= MAX_SEEN or now-next(iter(self.seen.values())) >= SEEN_AGE):
            self.seen.popitem(last=False)

    def on_message(self, client, userdata, message):
        # MQTT thread queues the original envelope. The serial owner sends it on
        # its own main thread under the common RF lock.
        if self.stopped.is_set() or not self.ready.is_set() or not self.downlink or message.retain:
            return
        if not valid_topic(message.topic, self.prefix):
            return
        if message.topic.rsplit("/", 1)[-1].lower() == f"!{self.own_num:08x}":
            return
        data = bytes(message.payload)
        ident = self.decode(data, reject_own=True)
        if not ident:
            return
        now = time.monotonic()
        with self.seen_lock:
            self.prune_seen(now)
            if ident in self.seen:
                return
            try:
                self.inbox.put_nowait((message.topic, data, now))
            except queue.Full:
                log("MQTT downlink queue full; packet dropped")
                return
            self.seen[ident] = now

    def release_guard(self):
        if self.guard_file is not None:
            self.guard_file.close()  # releases flock
            self.guard_file = None

    def pump(self):
        """Nonblocking from the serial owner's loop; no other serial writer."""
        if self.guard_file is not None:
            if time.monotonic() < self.guard_until:
                return
            self.release_guard()
            return  # give waiting alert senders a chance to take the lock
        if self.inbox.empty() or not self.ready.is_set() or self.stopped.is_set():
            return
        lock = (config.DATA / "rf.lock").open("a")
        try:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            try:
                topic, data, queued_at = self.inbox.get_nowait()
            except queue.Empty:
                return
            if time.monotonic() - queued_at > 120:
                log("MQTT downlink stale; dropped")
                return
            try:
                if hasattr(self.radio, "sendMqttClientProxyMessage"):
                    self.radio.sendMqttClientProxyMessage(topic, data)
                else:
                    # Meshtastic 2.7.x-compatible wire format when helper absent.
                    from meshtastic.protobuf import mesh_pb2
                    msg = mesh_pb2.ToRadio()
                    msg.mqttClientProxyMessage.topic = topic
                    msg.mqttClientProxyMessage.data = data
                    self.radio._sendToRadio(msg)
                log(f"MQTT downlink submitted to radio: {topic}")
            except Exception as exc:
                log(f"MQTT downlink failed: {type(exc).__name__}")
            # An injected frame may trigger RF retransmission in the firmware.
            self.guard_until = time.monotonic() + config.RF_DELAY
            self.guard_file = lock
            lock = None
        finally:
            if lock is not None:
                lock.close()

    def close(self):
        self.stopped.set()
        self.ready.clear()
        self.release_guard()
        if self.subscribed:
            self.pub.unsubscribe(self.on_radio, TOPIC_EVENT)
        if self.started:
            self.client.disconnect()
            self.client.loop_stop()

def start_proxy(radio, pub):
    """MQTT failure must not take the working local gateway offline."""
    proxy = None
    try:
        proxy = MqttProxy(radio, pub)
        proxy.start()
        return proxy
    except Exception as exc:
        if proxy is not None:
            try:
                proxy.close()
            except Exception:
                pass
        log(f"MQTT proxy unavailable; local bridge still active: {type(exc).__name__}")
        if isinstance(exc, ValueError):
            log(str(exc))
        return None
