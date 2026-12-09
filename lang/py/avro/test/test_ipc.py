#!/usr/bin/env python3

##
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
import json
import socket
import struct
import threading
import time
import unittest

import avro.errors
import avro.io
import avro.ipc
import avro.protocol


def _protocol(extra_field=False):
    message_fields = [
        {"name": "to", "type": "string"},
        {"name": "from", "type": "string"},
        {"name": "body", "type": ["string", "null"]},
    ]
    if extra_field:
        # A newer/older compatible version: an extra field with a default.
        message_fields.append({"name": "priority", "type": "int", "default": 0})
    spec = {
        "namespace": "example.proto",
        "protocol": "Mail",
        "types": [
            {"name": "Message", "type": "record", "fields": message_fields},
            {"name": "Kind", "type": "enum", "symbols": ["greeting", "alert"]},
            {
                "name": "SendError",
                "type": "error",
                "fields": [{"name": "detail", "type": "string"}],
            },
        ],
        "messages": {
            "send": {
                "request": [
                    {"name": "message", "type": "Message"},
                    {"name": "kind", "type": "Kind"},
                    {"name": "tags", "type": {"type": "array", "items": "string"}},
                    {"name": "attrs", "type": {"type": "map", "values": "int"}},
                    {"name": "maybe", "type": ["null", "string", "int"]},
                    {"name": "blob", "type": "bytes"},
                ],
                "response": "string",
            },
            "replay": {"request": [], "response": "string"},
            "boom": {
                "request": [{"name": "x", "type": "int"}],
                "response": "null",
                "errors": ["SendError"],
            },
        },
    }
    return avro.protocol.parse(json.dumps(spec))


SERVER_PROTOCOL = _protocol(extra_field=True)
CLIENT_PROTOCOL = _protocol(extra_field=False)


class RecordingResponder(avro.ipc.Responder):
    def __init__(self):
        super().__init__(SERVER_PROTOCOL)
        self.invocations = []
        self.truncations = []
        self.errors = []
        self._lock = threading.Lock()

    def invoke(self, message, request):
        with self._lock:
            self.invocations.append((message.name, request))
        if message.name == "send":
            return f"to={request['message']['to']} kind={request['kind']} bytes={len(request['blob'])}"
        if message.name == "replay":
            return "replay"
        if message.name == "boom":
            raise avro.errors.AvroRemoteException({"example.proto.SendError": {"detail": "boom"}})
        raise RuntimeError("unknown message")

    def on_connection_truncated(self, connection, exception):
        with self._lock:
            self.truncations.append(str(exception))

    def on_connection_error(self, connection, exception):
        with self._lock:
            self.errors.append(str(exception))


def frame(payload, buffer_size=128):
    """Standard Avro framing, deliberately split into many small buffers."""
    out = bytearray()
    for i in range(0, len(payload), buffer_size):
        chunk = payload[i : i + buffer_size]
        out += struct.pack("!I", len(chunk))
        out += chunk
    out += b"\x00\x00\x00\x00"
    return bytes(out)


def recv_exact(rfile, n):
    data = b""
    while len(data) < n:
        chunk = rfile.read(n - len(data))
        if not chunk:
            raise EOFError("unexpected end of stream")
        data += chunk
    return data


def recv_frame(rfile):
    parts = []
    while True:
        (length,) = struct.unpack("!I", recv_exact(rfile, 4))
        if length == 0:
            return b"".join(parts)
        parts.append(recv_exact(rfile, length))


def decode_reply(blob):
    decoder = avro.io.BinaryDecoder(io.BytesIO(blob))
    avro.ipc.META_READER.read(decoder)
    is_error = decoder.read_boolean()
    if is_error:
        err = avro.io.DatumReader(avro.ipc.SYSTEM_ERROR_SCHEMA).read(decoder)
        return True, err
    return False, decoder


class TestIPC(unittest.TestCase):
    """The original placeholder/HTTP-transceiver tests."""

    def test_placeholder(self):
        pass

    def test_server_with_path(self):
        client_with_custom_path = avro.ipc.HTTPTransceiver("apache.org", 80, "/service/article")
        self.assertEqual("/service/article", client_with_custom_path.req_resource)

        client_with_default_path = avro.ipc.HTTPTransceiver("apache.org", 80)
        self.assertEqual("/", client_with_default_path.req_resource)


class SpooledMessageReaderTest(unittest.TestCase):
    def test_reassembles_message_across_buffers(self):
        stream = io.BytesIO(frame(b"hello world" * 50))
        reader = avro.ipc.SpooledMessageReader(stream)
        message = reader.read_message()
        self.assertEqual(message.read(), b"hello world" * 50)
        message.close()

    def test_clean_close_raises_connection_closed(self):
        reader = avro.ipc.SpooledMessageReader(io.BytesIO(b""))
        with self.assertRaises(avro.errors.ConnectionClosedException):
            reader.read_message()

    def test_truncated_length_header(self):
        reader = avro.ipc.SpooledMessageReader(io.BytesIO(b"\x00\x01"))
        with self.assertRaises(avro.errors.MessageTruncatedException):
            reader.read_message()

    def test_truncated_buffer_body(self):
        # Declares a 10-byte buffer but supplies only 4 and then ends.
        reader = avro.ipc.SpooledMessageReader(io.BytesIO(struct.pack("!I", 10) + b"abcd"))
        with self.assertRaises(avro.errors.MessageTruncatedException):
            reader.read_message()


class SocketServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.responder = RecordingResponder()
        cls.server = avro.ipc.AvroSocketServer(("127.0.0.1", 0), cls.responder)
        cls.host, cls.port = cls.server.server_address
        cls.server_thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.server_thread.start()
        # Wait for the accept loop to be running.
        time.sleep(0.05)

    @classmethod
    def tearDownClass(cls):
        cls.server.close()
        cls.server_thread.join(timeout=5)

    def _requestor(self, protocol=None):
        transceiver = avro.ipc.SocketTransceiver(self.host, self.port)
        return avro.ipc.SocketRequestor(protocol or CLIENT_PROTOCOL, transceiver), transceiver

    def _params(self, blob=b"\x00\x01" * 10, maybe="m"):
        return {
            "message": {"to": "alice", "from": "bob", "body": "hi"},
            "kind": "greeting",
            "tags": ["a", "b", "c"],
            "attrs": {"one": 1, "two": 2},
            "maybe": maybe,
            "blob": blob,
        }

    def test_basic_call_and_repeated_calls_on_one_connection(self):
        requestor, transceiver = self._requestor()
        try:
            self.assertFalse(transceiver.is_connected())
            result = requestor.request("send", self._params())
            # The stateful handshake has now succeeded and is not repeated.
            self.assertTrue(transceiver.is_connected())
            self.assertIn("to=alice", result)
            self.assertIn("bytes=20", result)
            # Many further calls on the same connection, no more handshakes.
            for _ in range(5):
                self.assertEqual(requestor.request("replay", {}), "replay")
            result = requestor.request("send", self._params(blob=b"x", maybe=7))
            self.assertIn("bytes=1", result)
        finally:
            transceiver.close()

    def test_all_parameter_types_round_trip(self):
        requestor, transceiver = self._requestor()
        try:
            # primitives (via record/enum), enum, record, array, map, union, bytes
            for maybe in (None, "text", 123):
                result = requestor.request("send", self._params(blob=b"data", maybe=maybe))
                self.assertIn("bytes=4", result)
            # null body union branch
            params = self._params()
            params["message"] = {**params["message"], "body": None}
            self.assertIn("to=alice", requestor.request("send", params))
        finally:
            transceiver.close()

    def test_response_uses_server_protocol(self):
        requestor, transceiver = self._requestor()
        try:
            # Both protocols declare a string response; the server writes it.
            self.assertEqual(requestor.request("replay", {}), "replay")
        finally:
            transceiver.close()

    def test_declared_application_error(self):
        requestor, transceiver = self._requestor()
        try:
            with self.assertRaises(avro.errors.AvroRemoteException) as ctx:
                requestor.request("boom", {"x": 1})
            self.assertIn("SendError", str(ctx.exception))
        finally:
            transceiver.close()

    def test_compatible_but_different_client_protocol(self):
        # The client lacks the server's extra field; schema resolution fills
        # the default and the call still works.
        before = len(self.responder.invocations)
        requestor, transceiver = self._requestor(CLIENT_PROTOCOL)
        try:
            result = requestor.request("send", self._params())
            self.assertIn("to=alice", result)
        finally:
            transceiver.close()
        invocations = [n for n, _ in self.responder.invocations[before:]]
        self.assertEqual(invocations, ["send"])

    def test_concurrent_different_version_connections(self):
        errors = []
        results = {}

        def worker(key, protocol, blob_size):
            try:
                requestor, transceiver = self._requestor(protocol)
                try:
                    blob = bytes((i % 256 for i in range(blob_size)))
                    params = self._params(blob=blob)
                    if protocol is SERVER_PROTOCOL:
                        # This writer's schema has the extra priority field.
                        params["message"] = {**params["message"], "priority": 9}
                    results[key] = requestor.request("send", params)
                finally:
                    transceiver.close()
            except Exception as e:  # pragma: no cover - reported below
                errors.append(e)

        threads = [
            threading.Thread(target=worker, args=("v1-a", CLIENT_PROTOCOL, 1024)),
            threading.Thread(target=worker, args=("v1-b", CLIENT_PROTOCOL, 4096)),
            threading.Thread(target=worker, args=("v2", SERVER_PROTOCOL, 2048)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertEqual(errors, [])
        self.assertIn("bytes=1024", results["v1-a"])
        self.assertIn("bytes=4096", results["v1-b"])
        self.assertIn("bytes=2048", results["v2"])

    def test_large_call_split_across_many_reads_invokes_callback_once(self):
        # Use a raw socket so the framed message is sent in tiny TCP writes.
        sock = socket.create_connection((self.host, self.port))
        try:
            transceiver = avro.ipc.SocketTransceiver(sock)
            requestor = avro.ipc.SocketRequestor(CLIENT_PROTOCOL, transceiver)
            requestor.request("replay", {})  # handshake
            before = len(self.responder.invocations)

            buf = io.BytesIO()
            encoder = avro.io.BinaryEncoder(buf)
            big = bytes((i % 256 for i in range(200_000)))
            requestor.write_call_request("send", self._params(blob=big), encoder)
            framed = frame(buf.getvalue(), buffer_size=37)  # many Avro buffers
            for i in range(0, len(framed), 13):  # many TCP writes
                sock.sendall(framed[i : i + 13])
                time.sleep(0.001)
            reply = recv_frame(transceiver._reader)
            is_error, value = decode_reply(reply)
            self.assertFalse(is_error, value)
            self.assertIn("bytes=200000", value.read_utf8())
            after = len(self.responder.invocations)
            self.assertEqual(after - before, 1)
            transceiver.close()
        finally:
            sock.close()

    def _negotiated_raw_socket(self):
        sock = socket.create_connection((self.host, self.port))
        transceiver = avro.ipc.SocketTransceiver(sock)
        requestor = avro.ipc.SocketRequestor(CLIENT_PROTOCOL, transceiver)
        self.assertEqual(requestor.request("replay", {}), "replay")
        return sock, transceiver

    def test_malformed_complete_frames_return_rpc_error_and_keep_connection(self):
        sock, transceiver = self._negotiated_raw_socket()
        try:
            before = len(self.responder.invocations)

            # 1. Truncated parameters: frame ends mid-request-record.
            buf = io.BytesIO()
            enc = avro.io.BinaryEncoder(buf)
            avro.ipc.META_WRITER.write({}, enc)
            enc.write_utf8("send")
            sock.sendall(frame(buf.getvalue()))
            is_error, err = decode_reply(recv_frame(transceiver._reader))
            self.assertTrue(is_error)
            self.assertIn("expected", str(err))

            # 2. Illegal union branch.
            buf = io.BytesIO()
            enc = avro.io.BinaryEncoder(buf)
            avro.ipc.META_WRITER.write({}, enc)
            enc.write_utf8("send")
            enc.write_utf8("alice")  # message.to
            enc.write_utf8("bob")  # message.from
            enc.write_long(1)  # body union -> null branch
            enc.write_long(0)  # enum greeting
            enc.write_long(0)  # empty array
            enc.write_long(0)  # empty map
            enc.write_long(99)  # illegal branch for ["null","string","int"]
            sock.sendall(frame(buf.getvalue()))
            is_error, err = decode_reply(recv_frame(transceiver._reader))
            self.assertTrue(is_error)
            self.assertIn("branch index 99", str(err))

            # 3. Trailing data after otherwise-complete parameters.
            buf = io.BytesIO()
            enc = avro.io.BinaryEncoder(buf)
            avro.ipc.META_WRITER.write({}, enc)
            enc.write_utf8("replay")
            enc.write_boolean(True)  # one stray byte
            sock.sendall(frame(buf.getvalue()))
            is_error, err = decode_reply(recv_frame(transceiver._reader))
            self.assertTrue(is_error)
            self.assertIn("Trailing data", str(err))

            # No callback ran for any of the three malformed frames.
            self.assertEqual(len(self.responder.invocations), before)

            # The connection is still usable: a clean call succeeds.
            good = io.BytesIO()
            enc = avro.io.BinaryEncoder(good)
            avro.ipc.META_WRITER.write({}, enc)
            enc.write_utf8("replay")
            sock.sendall(frame(good.getvalue()))
            is_error, value = decode_reply(recv_frame(transceiver._reader))
            self.assertFalse(is_error, value)
            self.assertEqual(value.read_utf8(), "replay")
            transceiver.close()
        finally:
            sock.close()

    def test_unknown_message_is_rpc_error_without_callback(self):
        sock, transceiver = self._negotiated_raw_socket()
        try:
            before = len(self.responder.invocations)
            buf = io.BytesIO()
            enc = avro.io.BinaryEncoder(buf)
            avro.ipc.META_WRITER.write({}, enc)
            enc.write_utf8("does_not_exist")
            sock.sendall(frame(buf.getvalue()))
            is_error, err = decode_reply(recv_frame(transceiver._reader))
            self.assertTrue(is_error)
            self.assertIn("Unknown remote message", str(err))
            self.assertEqual(len(self.responder.invocations), before)
            transceiver.close()
        finally:
            sock.close()

    def test_transport_truncation_is_reported_and_isolates_connections(self):
        # A connection that vanishes mid-frame after a completed handshake.
        sock, transceiver = self._negotiated_raw_socket()
        sock.sendall(struct.pack("!I", 4096) + b"partial")
        sock.close()
        transceiver.close()

        # Give the server thread a moment to observe the disconnect.
        deadline = time.monotonic() + 5
        while not self.responder.truncations and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(len(self.responder.truncations), 1)

        # Other connections continue to work normally.
        requestor, good_xc = self._requestor()
        try:
            self.assertEqual(requestor.request("replay", {}), "replay")
        finally:
            good_xc.close()

    def test_context_manager_closes_transceiver(self):
        with avro.ipc.SocketTransceiver(self.host, self.port) as transceiver:
            requestor = avro.ipc.SocketRequestor(CLIENT_PROTOCOL, transceiver)
            self.assertEqual(requestor.request("replay", {}), "replay")
        self.assertTrue(transceiver.sock._closed)


if __name__ == "__main__":  # pragma: no coverage
    unittest.main()
