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
import logging
import socket
import struct
import unittest
from threading import Event, Lock, Thread
from time import monotonic, sleep
from unittest import mock

from orjson import dumps, loads
from paho.mqtt.packettypes import PacketTypes

import tb_device_mqtt
from tb_device_mqtt import DEFAULT_RATE_LIMIT_PERCENTAGE, RPC_REQUEST_TOPIC, RPC_RESPONSE_TOPIC, TBDeviceMqttClient
from tb_gateway_mqtt import TBGatewayMqttClient

TIMEOUT_WARNING = "No service configuration after"


def read_varint(stream):
    value, shift = 0, 0
    while True:
        byte = stream.read(1)[0]
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value
        shift += 7


def varint(value):
    encoded = bytearray()
    while True:
        byte, value = value & 0x7F, value >> 7
        encoded.append(byte | 0x80 if value else byte)
        if not value:
            return bytes(encoded)


class MqttPeer(Thread):
    """Loopback MQTT 5 server that acknowledges what the client sends and answers its getSessionLimits
    request only when the test calls answer()."""

    def __init__(self):
        super().__init__(daemon=True)
        self.lock = Lock()
        self.requested = Event()
        self.request_topic = None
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
                self.receive(header[0], io.BytesIO(stream.read(read_varint(stream))))
        except (OSError, ValueError, IndexError):
            return

    def receive(self, header, body):
        kind = header >> 4
        if kind == PacketTypes.CONNECT:
            self.send(b"\x20\x03\x00\x00\x00")
        elif kind == PacketTypes.SUBSCRIBE:  # one filter per packet, as the client sends them
            self.send(b"\x90\x04" + body.read(2) + b"\x00\x01")
        elif kind == PacketTypes.PUBLISH:
            topic = body.read(struct.unpack("!H", body.read(2))[0]).decode()
            if (header >> 1) & 3:
                self.send(b"\x40\x03" + body.read(2) + b"\x00")
            body.read(read_varint(body))
            if topic.startswith(RPC_REQUEST_TOPIC) and loads(body.read())["method"] == "getSessionLimits":
                self.request_topic = topic
                self.requested.set()

    def send(self, packet):
        with self.lock:
            self.conn.sendall(packet)

    def answer(self, response):
        topic = (RPC_RESPONSE_TOPIC + self.request_topic[len(RPC_REQUEST_TOPIC):]).encode()
        body = struct.pack("!H", len(topic)) + topic + b"\x00" + dumps(response)
        self.send(b"\x30" + varint(len(body)) + body)

    def close(self):
        """Drops the client's connection and stops listening, so a reconnect is refused."""
        with self.lock:
            if self.conn is not None:
                try:
                    self.conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.conn.close()
        self.server.close()


@mock.patch.object(tb_device_mqtt, "SERVICE_CONFIGURATION_TIMEOUT", 0.5)
class ServiceConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.warnings = []
        handler = logging.Handler(logging.WARNING)
        handler.emit = lambda record: self.warnings.append(record.getMessage())
        logger = logging.getLogger("tb_connection")
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)

    def start(self, client_class=TBDeviceMqttClient):
        peer = MqttPeer()
        peer.start()
        self.addCleanup(peer.join, 5)
        self.addCleanup(peer.close)
        client = client_class("127.0.0.1", peer.port, "token")
        self.addCleanup(client.disconnect)
        self.addCleanup(client.stop)
        return peer, client

    def connect(self, peer, client):
        client.connect()
        self.assertTrue(peer.requested.wait(5), "the client sent no getSessionLimits request")

    def wait_until(self, condition, failure):
        deadline = monotonic() + 5
        while not condition():
            self.assertLess(monotonic(), deadline, failure)
            sleep(0.01)

    def wait_for_limits(self, client):
        self.wait_until(lambda: client.rate_limits_received, "rate_limits_received never turned true")

    def timeout_warned(self):
        return any(TIMEOUT_WARNING in line for line in self.warnings)

    def test_device_client_goes_on_when_the_broker_never_answers(self):
        peer, client = self.start()
        self.connect(peer, client)
        self.wait_for_limits(client)
        self.assertTrue(self.timeout_warned())
        self.assertEqual(8196, client.max_payload_size)

    def test_answer_after_the_deadline_is_applied(self):
        peer, client = self.start()
        self.connect(peer, client)
        self.wait_for_limits(client)
        peer.answer({"rateLimits": {}, "maxPayloadSize": 1000})
        self.wait_until(lambda: client.max_payload_size == int(1000 * DEFAULT_RATE_LIMIT_PERCENTAGE / 100),
                        "the answer after the deadline was not applied")

    def test_gateway_client_goes_on_when_the_broker_never_answers(self):
        peer, client = self.start(TBGatewayMqttClient)
        self.connect(peer, client)
        self.wait_for_limits(client)

    def test_answer_in_time_is_applied(self):
        peer, client = self.start()
        self.connect(peer, client)
        peer.answer({"rateLimits": {}, "maxPayloadSize": 1000, "maxInflightMessages": 50})
        self.wait_for_limits(client)
        self.assertEqual(int(1000 * DEFAULT_RATE_LIMIT_PERCENTAGE / 100), client.max_payload_size)
        sleep(tb_device_mqtt.SERVICE_CONFIGURATION_TIMEOUT + 0.5)
        self.assertFalse(self.timeout_warned())

    def test_deadline_does_not_outlive_its_connection(self):
        peer, client = self.start()
        self.connect(peer, client)
        peer.close()
        sleep(tb_device_mqtt.SERVICE_CONFIGURATION_TIMEOUT + 1)
        self.assertFalse(client.rate_limits_received)


if __name__ == "__main__":
    unittest.main()
