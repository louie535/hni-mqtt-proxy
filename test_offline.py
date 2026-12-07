import sys
import types
import unittest
import threading
import tempfile
import queue
from pathlib import Path
from collections import OrderedDict
from types import SimpleNamespace as NS
cfg = types.ModuleType("config")
cfg.DATA = Path("/tmp")
cfg.RF_DELAY = 10
sys.modules["config"] = cfg
import mqtt_proxy as proxy

PREFIX = "msh/US/2/e/ExampleChannel/"
TOPIC = PREFIX + "!00000022"
def envelope(sender=22, dest=0xffffffff, ident=123, channel="ExampleChannel", gateway="!00000022", encrypted=True):
    packet=NS(id=ident,to=dest,encrypted=b"opaque",WhichOneof=lambda key: "encrypted" if encrypted else "decoded")
    setattr(packet,"from",sender)
    return NS(channel_id=channel,gateway_id=gateway,packet=packet,HasField=lambda key: True)

class Tests(unittest.TestCase):
    def test_topic(self):
        self.assertTrue(proxy.valid_topic(TOPIC,PREFIX))
        for t in ("msh/US/2/e/LongFast/!00000022","msh/EU/2/e/ExampleChannel/!123",
                  PREFIX+"+",PREFIX,PREFIX+"x/y","msh/US/2/map/!123"):
            self.assertFalse(proxy.valid_topic(t,PREFIX))
    def test_envelope(self):
        self.assertEqual(proxy.packet_identity(envelope(),"ExampleChannel",11),(22,123))
        for env in (envelope(sender=11),envelope(dest=11),envelope(ident=0),
                    envelope(channel="Other"),envelope(gateway="!0000000b"),envelope(encrypted=False)):
            self.assertIsNone(proxy.packet_identity(env,"ExampleChannel",11))
    def setup_proxy(self):
        p=proxy.MqttProxy.__new__(proxy.MqttProxy)
        p.radio=NS(sendMqttClientProxyMessage=lambda t,d: self.sent.append((t,d)))
        p.ready=threading.Event(); p.ready.set(); p.stopped=threading.Event()
        p.uplink=True; p.downlink=True; p.prefix=PREFIX; p.own_num=11
        p.seen=OrderedDict(); p.seen_lock=threading.Lock()
        p.inbox=queue.Queue(proxy.MAX_INBOX)
        p.decode=lambda data,reject_own=False:(22,123)
        p.mqtt=NS(MQTT_ERR_SUCCESS=0)
        p.client=NS(publish=lambda topic,data,**kw: (self.pub.append((topic,data)) or NS(rc=0)))
        p.guard_file=None; p.guard_until=0
        self.sent=[]; self.pub=[]
        return p
    def test_downlink_dedup_and_filter(self):
        p=self.setup_proxy()
        for topic,retain in ((TOPIC,True),("msh/US/2/e/LongFast/!xx",False),(PREFIX+"!0000000b",False)):
            p.on_message(None,None,NS(topic=topic,retain=retain,payload=b"ciphertext"))
        self.assertEqual(p.inbox.qsize(),0)
        m=NS(topic=TOPIC,retain=False,payload=b"ciphertext")
        p.on_message(None,None,m); p.on_message(None,None,m)
        self.assertEqual(p.inbox.qsize(),1)
        # Firmware echo of the downlinked packet is not published back.
        p.on_radio(NS(topic=TOPIC,retained=False,data=b"ciphertext",WhichOneof=lambda k:"data"),p.radio)
        self.assertEqual(self.pub,[])
    def test_uplink_dedup(self):
        p=self.setup_proxy()
        m=NS(topic=TOPIC,retained=False,data=b"ciphertext",WhichOneof=lambda k:"data")
        p.on_radio(m,p.radio); p.on_radio(m,p.radio)
        self.assertEqual(self.pub,[(TOPIC,b"ciphertext")])
        p.on_message(None,None,NS(topic=TOPIC,retain=False,payload=b"ciphertext"))
        self.assertEqual(p.inbox.qsize(),0)
    def test_shared_rf_lock(self):
        p=self.setup_proxy()
        p.on_message(None,None,NS(topic=TOPIC,retain=False,payload=b"ciphertext"))
        with tempfile.TemporaryDirectory() as d:
            cfg.DATA=Path(d)
            import fcntl
            with (cfg.DATA/"rf.lock").open("a") as lock:
                fcntl.flock(lock,fcntl.LOCK_EX)
                p.pump()
                self.assertEqual(self.sent,[])
                self.assertEqual(p.inbox.qsize(),1)
            p.pump()
            self.assertEqual(self.sent,[(TOPIC,b"ciphertext")])
            self.assertIsNotNone(p.guard_file)
            p.release_guard()
if __name__=="__main__":
    unittest.main()
