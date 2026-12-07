#!/usr/bin/env python3
"""One-way HNI chat bridge, sole owner of Meshtastic USB.

Existing sender.py submits Meshtastic TX over a private Unix socket.
Incoming HNI chat is forwarded using the existing MeshCore sender and RF lock.
"""
import argparse
import fcntl
import json
import queue
import re
import socket
import socketserver
import sqlite3
import threading
import time

import config
from shared_utils import MAX_BYTES, packets, clean, log

SOCKET = config.DATA / "meshtastic_bridge.sock"
ENABLE = config.DATA / "bridge_forward.enabled"
BROADCAST = 0xFFFFFFFF
# Reject other automation identities as well as this radio's own numeric ID.
BLOCK_NAMES = {clean(name).casefold() for name in getattr(config, "BLOCK_NAMES", ())}
AUTOMATION = re.compile(
    r"(?i)^(?:\[\d+/\d+\]\s*)?(?:[^\w\[]*\s*)?"
    r"(?:NWS\b|EAS\b|HNI\s+(?:WX\b|.*\b(?:EAS|Gateway)\b)|"
    r"Weather\s+(?:Conditions|Update|Alert|Advisory|Warning)\b|"
    r"Monthly\s+Gateway\s+Test\b|\[MT:|\[MC:)"
)
MAX_QUEUE = 20

def blocked_name(value):
    return clean(value).casefold() in BLOCK_NAMES

def eligible_chat(packet, own_num, nodes):
    """Return sender, text, packet ID or None. Fail closed on missing metadata."""
    if packet.get("channel") != config.CHANNEL or packet.get("to") != BROADCAST:
        return None
    sender = packet.get("from")
    ident = packet.get("id")
    if not isinstance(sender, int) or sender == own_num or not isinstance(ident, int) or not ident:
        return None
    decoded = packet.get("decoded", {})
    if decoded.get("portnum") != "TEXT_MESSAGE_APP":
        return None
    message = decoded.get("text")
    if not isinstance(message, str):
        return None
    message = clean(message)
    if not message or AUTOMATION.search(message):
        return None
    user = (nodes or {}).get(sender, {}).get("user", {})
    if any(blocked_name(user.get(key)) for key in ("shortName", "longName")):
        return None
    name = clean(user.get("shortName") or user.get("longName") or f"!{sender:08x}")
    name = name.replace("[", "").replace("]", "")[:24]
    return sender, ident, f"[MT:{name}] {message}"

def client_send(channel=None, message=None):
    request = {"op": "ping"} if channel is None else {"op": "send", "channel": channel, "text": message}
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(38)
        sock.connect(str(SOCKET))
        sock.sendall((json.dumps(request, ensure_ascii=False) + "\n").encode())
        with sock.makefile("rb") as stream:
            data = json.loads(stream.readline(4096))
    if not data.get("ok"):
        raise RuntimeError(data.get("error", "bridge failed"))
    print("Meshtastic listener ready" if channel is None else "Meshtastic radio accepted packet (not RF delivery confirmation)", flush=True)

class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(5)
        try:
            data = json.loads(self.rfile.readline(4096))
            if data.get("op") == "ping":
                result = {"ok": True}
            elif data.get("op") == "send":
                ch, msg = data["channel"], data["text"]
                if ch not in (0, config.CHANNEL) or not isinstance(msg, str) or not msg or len(msg.encode()) > MAX_BYTES:
                    raise ValueError("Invalid outbound message")
                self.server.radio.sendText(msg, channelIndex=ch)
                result = {"ok": True}
            else:
                raise ValueError("Unknown operation")
        except Exception as exc:
            log(f"Meshtastic local request failed: {type(exc).__name__}")
            result = {"ok": False, "error": type(exc).__name__}
        try:
            self.wfile.write((json.dumps(result) + "\n").encode())
        except OSError:
            pass

def worker(inbox, stop):
    from sender import radio_send
    with sqlite3.connect(config.DATA / "bridge_seen.sqlite3") as db:
        db.execute("CREATE TABLE IF NOT EXISTS seen (sender INTEGER, packet INTEGER, stamp REAL, PRIMARY KEY(sender,packet))")
        db.commit()
        while not stop.is_set():
            try:
                sender, ident, message = inbox.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                if not ENABLE.exists():
                    log(f"Bridge preview (not forwarded): {message}")
                    continue
                db.execute("DELETE FROM seen WHERE stamp < ?", (time.time()-86400,))
                result = db.execute("INSERT OR IGNORE INTO seen VALUES (?,?,?)", (sender, ident, time.time()))
                db.commit()
                if not result.rowcount:
                    continue
                # Mark before RF submission: never retry ambiguous sends.
                for part in packets(message):
                    if stop.is_set() or not ENABLE.exists():
                        break
                    if not radio_send("meshcore", part, config.CHANNEL):
                        log("Bridge RF submission failed; not retried to avoid duplicates")
                        break
            except Exception as exc:
                log(f"Bridge worker error: {type(exc).__name__}")

def serve():
    from meshtastic.serial_interface import SerialInterface
    from pubsub import pub
    with (config.DATA / "bridge_owner.lock").open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stop = threading.Event()
        inbox = queue.Queue(MAX_QUEUE)
        radio = None
        mqtt_proxy = None
        def lost(interface):
            if radio is not None and interface is radio:
                stop.set()
        def receive(packet, interface):
            if stop.is_set() or interface is not radio:
                return
            try:
                item = eligible_chat(packet, radio.localNode.nodeNum, radio.nodesByNum)
                if item:
                    try:
                        inbox.put_nowait(item)
                    except queue.Full:
                        log("Bridge queue full; new chat dropped")
            except Exception as exc:
                log(f"Bridge receive filter error: {type(exc).__name__}")
        pub.subscribe(lost, "meshtastic.connection.lost")
        pub.subscribe(receive, "meshtastic.receive.text")
        try:
            radio = SerialInterface(devPath=config.MESHTASTIC_PORT)
            channels = radio.localNode.channels
            if config.CHANNEL >= len(channels) or channels[config.CHANNEL].settings.name != config.CHANNEL_NAME:
                raise RuntimeError("Meshtastic configured channel verification failed")
            from mqtt_proxy import start_proxy
            mqtt_proxy = start_proxy(radio, pub)
            SOCKET.unlink(missing_ok=True)
            with socketserver.UnixStreamServer(str(SOCKET), Handler) as server:
                SOCKET.chmod(0o600)
                server.radio = radio
                server.timeout = 0.5
                thread = threading.Thread(target=worker, args=(inbox, stop), daemon=True)
                thread.start()
                log(f"HNI bridge ready; forwarding {'enabled' if ENABLE.exists() else 'preview only'}")
                while not stop.is_set():
                    if not thread.is_alive():
                        raise RuntimeError("Bridge worker stopped")
                    server.handle_request()
                    if mqtt_proxy is not None:
                        try:
                            mqtt_proxy.pump()
                        except Exception as exc:
                            log(f"MQTT proxy paused: {type(exc).__name__}")
                            try:
                                mqtt_proxy.close()
                            except Exception:
                                pass
                            mqtt_proxy = None
        finally:
            stop.set()
            if mqtt_proxy is not None:
                try:
                    mqtt_proxy.close()
                except Exception:
                    pass
            SOCKET.unlink(missing_ok=True)
            if radio is not None:
                radio.close()
    raise SystemExit("Meshtastic disconnected; restarting listener")

def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--serve", action="store_true")
    group.add_argument("--ping", action="store_true")
    group.add_argument("--send", nargs=2, metavar=("CHANNEL", "TEXT"))
    args = parser.parse_args()
    if args.serve:
        serve()
    elif args.ping:
        client_send()
    else:
        client_send(int(args.send[0]), args.send[1])

if __name__ == "__main__":
    main()
