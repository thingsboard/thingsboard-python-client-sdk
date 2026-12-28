# Copyright 2025. ThingsBoard
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
import socket
import struct
import unittest
from threading import Lock, Thread, Timer
from time import monotonic, sleep

from paho.mqtt.client import MQTTMessageInfo
from paho.mqtt.packettypes import PacketTypes

from tb_device_mqtt import TBDeviceMqttClient, TBPublishInfo, TELEMETRY_TOPIC
from tb_gateway_mqtt import TBGatewayMqttClient, GATEWAY_ATTRIBUTES_REQUEST_TOPIC, GATEWAY_TELEMETRY_TOPIC


def read_varint(stream):
    value, shift = 0, 0
    while True:
        byte = stream.read(1)[0]
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value
        shift += 7


class MqttPeer(Thread):
    """Loopback MQTT 5 server. A QoS 1 publish on `topic` gets `reason_code` in its PUBACK, or no PUBACK
    until release() while `hold` is set; any other publish is acknowledged with success."""

    def __init__(self, topic, reason_code=0x00, hold=False):
        super().__init__(daemon=True)
        self.topic = topic
        self.reason_code = reason_code
        self.hold = hold
        self.held = []
        self.lock = Lock()
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(1)
        self.port = self.server.getsockname()[1]
        self.conn = None

    def run(self):
        try:
            self.conn, _ = self.server.accept()
            stream = self.conn.makefile("rb")
            while True:
                header = stream.read(1)
                if not header:
                    return
                self.answer(header[0], io.BytesIO(stream.read(read_varint(stream))))
        except (OSError, ValueError, IndexError):
            return

    def answer(self, header, body):
        kind = header >> 4
        if kind == PacketTypes.CONNECT:
            self.send(b"\x20\x03\x00\x00\x00")
        elif kind == PacketTypes.SUBSCRIBE:  # one filter per packet, as the client sends them
            self.send(b"\x90\x04" + body.read(2) + b"\x00\x01")
        elif kind == PacketTypes.PINGREQ:
            self.send(b"\xd0\x00")
        elif kind == PacketTypes.PUBLISH and (header >> 1) & 3 == 1:
            topic = body.read(struct.unpack("!H", body.read(2))[0]).decode()
            mid = body.read(2)
            with self.lock:
                if topic == self.topic and self.hold:
                    self.held.append(mid)
                    return
            self.send(b"\x40\x03" + mid + bytes([self.reason_code if topic == self.topic else 0x00]))

    def send(self, packet):
        with self.lock:
            self.conn.sendall(packet)

    def release(self):
        with self.lock:
            self.hold = False
            held, self.held = self.held, []
        for mid in held:
            self.send(b"\x40\x03" + mid + b"\x00")

    def close(self):
        for sock in (self.conn, self.server):
            if sock is not None:
                sock.close()


class PublishConfirmationTests(unittest.TestCase):
    def connect(self, peer, client):
        peer.start()
        self.addCleanup(peer.join, 5)
        self.addCleanup(peer.close)
        self.addCleanup(client.disconnect)
        self.addCleanup(client.stop)
        client.connect()
        deadline = monotonic() + 5
        while not client.is_connected():
            self.assertLess(monotonic(), deadline, "the client did not connect")
            sleep(0.01)
        return client

    def device(self, reason_code=0x00, hold=False, **options):
        peer = MqttPeer(TELEMETRY_TOPIC, reason_code, hold)
        return peer, self.connect(peer, TBDeviceMqttClient("127.0.0.1", peer.port, "token", **options))

    def test_refused_publish_fails_when_enabled(self):
        _, client = self.device(0x87, fail_on_puback_error=True)
        info = client.send_telemetry({"temperature": 21})
        self.assertEqual(135, info.get())
        with self.assertRaises(RuntimeError):
            info.message_info[0].is_published()

    def test_refused_publish_succeeds_by_default(self):
        _, client = self.device(0x87)
        self.assertEqual(0, client.send_telemetry({"temperature": 21}).get())

    def test_accepted_publish_succeeds_when_enabled(self):
        # 0x10, no matching subscribers, is a nonzero reason code that still means success.
        _, client = self.device(0x10, fail_on_puback_error=True)
        self.assertEqual(0, client.send_telemetry({"temperature": 21}).get())

    def test_quota_refusal_fails_when_enabled(self):
        _, client = self.device(0x97, fail_on_puback_error=True)
        self.assertEqual(151, client.send_telemetry({"temperature": 21}).get())

    def test_get_takes_the_ack_wait(self):
        peer, client = self.device(hold=True)
        info = client.send_telemetry({"temperature": 21})
        self.assertEqual(0, info.get(timeout=0.2))
        self.assertFalse(any(part.is_published() for part in info.message_info))
        release = Timer(1.5, peer.release)
        self.addCleanup(release.cancel)
        release.start()
        self.assertEqual(0, info.get(timeout=5))
        self.assertTrue(all(part.is_published() for part in info.message_info))

    def test_get_takes_the_wait_for_a_message_never_sent(self):
        # What a stopped client returns: a single message info that is never acknowledged.
        info = TBPublishInfo(MQTTMessageInfo(None))
        started = monotonic()
        self.assertEqual(0, info.get(timeout=1.5))
        self.assertGreaterEqual(monotonic() - started, 1.4)
        waiter = Thread(target=info.get, daemon=True)
        started = monotonic()
        waiter.start()
        waiter.join(5)
        self.assertFalse(waiter.is_alive(), "get() with no timeout did not return")
        self.assertGreaterEqual(monotonic() - started, 0.9)

    def test_gateway_client_passes_the_option_on(self):
        peer = MqttPeer(GATEWAY_TELEMETRY_TOPIC, 0x87)
        client = self.connect(peer, TBGatewayMqttClient("127.0.0.1", peer.port, "token",
                                                        fail_on_puback_error=True))
        self.assertEqual(135, client.gw_send_telemetry("Device A", {"temperature": 21}).get())

    def test_gateway_refused_attribute_request_fails_when_enabled(self):
        # The gateway client handles 0x83 on an attribute request itself, before the device client's handler.
        peer = MqttPeer(GATEWAY_ATTRIBUTES_REQUEST_TOPIC, 0x83)
        client = self.connect(peer, TBGatewayMqttClient("127.0.0.1", peer.port, "token",
                                                        fail_on_puback_error=True))
        info = client.gw_request_shared_attributes("Device A", ["mode"], lambda *args: None)
        self.assertEqual(131, info.get())


if __name__ == "__main__":
    unittest.main()
