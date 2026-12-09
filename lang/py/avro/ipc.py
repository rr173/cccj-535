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

"""Support for inter-process calls."""

import http.client
import io
import os
import select
import socket
import struct
import tempfile
import threading
import time

import avro.errors
import avro.io
import avro.protocol
import avro.schema

_heap_configured = False


def _configure_glibc_heap():
    """Ask glibc to return large freed blocks to the OS promptly.

    A thread-per-connection server decodes each call on its worker thread. A
    large ``bytes`` attachment freed at the end of a call would otherwise be
    kept resident in that thread's malloc arena, so the resident set grew by
    roughly one payload per served connection. Pinning the trim and mmap
    thresholds makes glibc reclaim or unmap such blocks instead of caching
    them per arena. This is best-effort and only affects glibc-based systems;
    elsewhere it is silently a no-op. It is process-global, so it runs at most
    once, when the first connection-based server is created.
    """
    global _heap_configured
    if _heap_configured:
        return
    _heap_configured = True
    try:
        import ctypes

        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        # mallopt option numbers are part of the glibc ABI and are negative
        # parameters (M_TRIM_THRESHOLD == -1, M_MMAP_THRESHOLD == -3).
        small_threshold = 128 * 1024
        libc.mallopt(-1, small_threshold)
        libc.mallopt(-3, small_threshold)
    except Exception:
        # Non-glibc libc, missing symbol, or an unsupported platform: the
        # server still works, only the aggressive heap reclaim is unavailable.
        pass


def _load(name):
    dir_path = os.path.dirname(__file__)
    rsrc_path = os.path.join(dir_path, name)
    with open(rsrc_path) as f:
        return f.read()


HANDSHAKE_REQUEST_SCHEMA_JSON = _load("HandshakeRequest.avsc")
HANDSHAKE_RESPONSE_SCHEMA_JSON = _load("HandshakeResponse.avsc")
HANDSHAKE_REQUEST_SCHEMA = avro.schema.parse(HANDSHAKE_REQUEST_SCHEMA_JSON)
HANDSHAKE_RESPONSE_SCHEMA = avro.schema.parse(HANDSHAKE_RESPONSE_SCHEMA_JSON)

HANDSHAKE_REQUESTOR_WRITER = avro.io.DatumWriter(HANDSHAKE_REQUEST_SCHEMA)
HANDSHAKE_REQUESTOR_READER = avro.io.DatumReader(HANDSHAKE_RESPONSE_SCHEMA)
HANDSHAKE_RESPONDER_WRITER = avro.io.DatumWriter(HANDSHAKE_RESPONSE_SCHEMA)
HANDSHAKE_RESPONDER_READER = avro.io.DatumReader(HANDSHAKE_REQUEST_SCHEMA)

META_SCHEMA = avro.schema.parse('{"type": "map", "values": "bytes"}')
META_WRITER = avro.io.DatumWriter(META_SCHEMA)
META_READER = avro.io.DatumReader(META_SCHEMA)

SYSTEM_ERROR_SCHEMA = avro.schema.parse('["string"]')

# protocol cache
REMOTE_HASHES = {}
REMOTE_PROTOCOLS = {}

BIG_ENDIAN_INT_STRUCT = struct.Struct("!I")
BUFFER_HEADER_LENGTH = 4
BUFFER_SIZE = 8192
# Largest single read issued while reassembling a frame. A declared Avro
# buffer may be arbitrarily large; reading at most this many bytes per call
# bounds the transient allocation per connection regardless of frame size.
READ_CHUNK_SIZE = 64 * 1024

#
# Base IPC Classes (Requestor/Responder)
#


class BaseRequestor:
    """Base class for the client side of a protocol interaction."""

    def __init__(self, local_protocol, transceiver):
        self._local_protocol = local_protocol
        self._transceiver = transceiver
        self._remote_protocol = None
        self._remote_hash = None
        self._send_protocol = None

    # read-only properties
    @property
    def local_protocol(self):
        return self._local_protocol

    @property
    def transceiver(self):
        return self._transceiver

    # read/write properties
    @property
    def remote_protocol(self):
        return self._remote_protocol

    @remote_protocol.setter
    def remote_protocol(self, new_remote_protocol):
        self._remote_protocol = new_remote_protocol
        REMOTE_PROTOCOLS[self.transceiver.remote_name] = self.remote_protocol

    @property
    def remote_hash(self):
        return self._remote_hash

    @remote_hash.setter
    def remote_hash(self, new_remote_hash):
        self._remote_hash = new_remote_hash
        REMOTE_HASHES[self.transceiver.remote_name] = self.remote_hash

    @property
    def send_protocol(self):
        return self._send_protocol

    @send_protocol.setter
    def send_protocol(self, new_send_protocol):
        self._send_protocol = new_send_protocol

    def request(self, message_name, request_datum):
        """
        Writes a request message and reads a response or error message.
        """
        # build handshake and call request
        buffer_writer = io.BytesIO()
        buffer_encoder = avro.io.BinaryEncoder(buffer_writer)
        self.write_handshake_request(buffer_encoder)
        self.write_call_request(message_name, request_datum, buffer_encoder)

        # send the handshake and call request; block until call response
        call_request = buffer_writer.getvalue()
        return self.issue_request(call_request, message_name, request_datum)

    def write_handshake_request(self, encoder):
        local_hash = self.local_protocol.md5
        remote_name = self.transceiver.remote_name
        remote_hash = REMOTE_HASHES.get(remote_name)
        if remote_hash is None:
            remote_hash = local_hash
            self.remote_protocol = self.local_protocol
        request_datum = {}
        request_datum["clientHash"] = local_hash
        request_datum["serverHash"] = remote_hash
        if self.send_protocol:
            request_datum["clientProtocol"] = str(self.local_protocol)
        HANDSHAKE_REQUESTOR_WRITER.write(request_datum, encoder)

    def write_call_request(self, message_name, request_datum, encoder):
        """
        The format of a call request is:
          * request metadata, a map with values of type bytes
          * the message name, an Avro string, followed by
          * the message parameters. Parameters are serialized according to
            the message's request declaration.
        """
        # request metadata (not yet implemented)
        request_metadata = {}
        META_WRITER.write(request_metadata, encoder)

        # message name
        message = self.local_protocol.messages.get(message_name)
        if message is None:
            raise avro.errors.AvroException(f"Unknown message: {message_name}")
        encoder.write_utf8(message.name)

        # message parameters
        self.write_request(message.request, request_datum, encoder)

    def write_request(self, request_schema, request_datum, encoder):
        datum_writer = avro.io.DatumWriter(request_schema)
        datum_writer.write(request_datum, encoder)

    def read_handshake_response(self, decoder):
        handshake_response = HANDSHAKE_REQUESTOR_READER.read(decoder)
        match = handshake_response.get("match")
        if match == "BOTH":
            self.send_protocol = False
            return True
        elif match == "CLIENT":
            if self.send_protocol:
                raise avro.errors.AvroException("Handshake failure.")
            self.remote_protocol = avro.protocol.parse(handshake_response.get("serverProtocol"))
            self.remote_hash = handshake_response.get("serverHash")
            self.send_protocol = False
            return True
        elif match == "NONE":
            if self.send_protocol:
                raise avro.errors.AvroException("Handshake failure.")
            self.remote_protocol = avro.protocol.parse(handshake_response.get("serverProtocol"))
            self.remote_hash = handshake_response.get("serverHash")
            self.send_protocol = True
            return False
        else:
            raise avro.errors.AvroException(f"Unexpected match: {match}")

    def read_call_response(self, message_name, decoder):
        """
        The format of a call response is:
          * response metadata, a map with values of type bytes
          * a one-byte error flag boolean, followed by either:
            o if the error flag is false,
              the message response, serialized per the message's response schema.
            o if the error flag is true,
              the error, serialized per the message's error union schema.
        """
        # response metadata
        META_READER.read(decoder)

        # remote response schema
        remote_message_schema = self.remote_protocol.messages.get(message_name)
        if remote_message_schema is None:
            raise avro.errors.AvroException(f"Unknown remote message: {message_name}")

        # local response schema
        local_message_schema = self.local_protocol.messages.get(message_name)
        if local_message_schema is None:
            raise avro.errors.AvroException(f"Unknown local message: {message_name}")

        # error flag
        if not decoder.read_boolean():
            writers_schema = remote_message_schema.response
            readers_schema = local_message_schema.response
            return self.read_response(writers_schema, readers_schema, decoder)
        else:
            writers_schema = remote_message_schema.errors
            readers_schema = local_message_schema.errors
            datum_reader = avro.io.DatumReader(writers_schema, readers_schema)
            raise avro.errors.AvroRemoteException(datum_reader.read(decoder))

    def read_response(self, writers_schema, readers_schema, decoder):
        datum_reader = avro.io.DatumReader(writers_schema, readers_schema)
        result = datum_reader.read(decoder)
        return result


class Requestor(BaseRequestor):
    def issue_request(self, call_request, message_name, request_datum):
        call_response = self.transceiver.transceive(call_request)

        # process the handshake and call response
        buffer_decoder = avro.io.BinaryDecoder(io.BytesIO(call_response))
        call_response_exists = self.read_handshake_response(buffer_decoder)
        if call_response_exists:
            return self.read_call_response(message_name, buffer_decoder)
        return self.request(message_name, request_datum)


class Responder:
    """Base class for the server side of a protocol interaction."""

    def __init__(self, local_protocol):
        self._local_protocol = local_protocol
        self._local_hash = self.local_protocol.md5
        self._protocol_cache = {}
        # The protocol cache is shared by every connection served by this
        # responder, so guard it against concurrent handshakes.
        self._protocol_cache_lock = threading.Lock()
        self.set_protocol_cache(self.local_hash, self.local_protocol)

    # read-only properties
    @property
    def local_protocol(self):
        return self._local_protocol

    @property
    def local_hash(self):
        return self._local_hash

    @property
    def protocol_cache(self):
        return self._protocol_cache

    # utility functions to manipulate protocol cache
    def get_protocol_cache(self, hash):
        return self.protocol_cache.get(hash)

    def set_protocol_cache(self, hash, protocol):
        with self._protocol_cache_lock:
            self.protocol_cache[hash] = protocol

    def respond(self, call_request):
        """
        Called by a server to deserialize a request, compute and serialize
        a response or error. Compare to 'handle()' in Thrift.

        This drives a whole self-contained message (handshake plus, usually,
        one call), as used by stateless transports such as HTTP. Connection
        based servers use :meth:`respond_connection` instead.
        """
        buffer_reader = io.BytesIO(call_request)
        buffer_decoder = avro.io.BinaryDecoder(buffer_reader)
        buffer_writer = io.BytesIO()
        buffer_encoder = avro.io.BinaryEncoder(buffer_writer)

        try:
            remote_protocol = self.process_handshake(buffer_decoder, buffer_encoder)
        except avro.errors.AvroException as e:
            # An unparseable handshake: answer with a system error only.
            buffer_writer = io.BytesIO()
            buffer_encoder = avro.io.BinaryEncoder(buffer_writer)
            self.write_system_error(buffer_encoder, {}, e)
            return buffer_writer.getvalue()
        # handshake failure: the handshake response is the whole reply
        if remote_protocol is None:
            return buffer_writer.getvalue()

        self.process_call(remote_protocol, buffer_decoder, buffer_encoder)
        return buffer_writer.getvalue()

    def respond_connection(self, connection, call_request, decoder=None, encoder=None):
        """Process one framed message on a persistent connection.

        ``connection`` is the :class:`ServerConnection` the message arrived on.
        Its negotiated remote protocol is reused once the handshake has
        succeeded, so subsequent messages carry no handshake. When the message
        includes a handshake it is processed first; otherwise the connection's
        existing negotiation is used.

        ``call_request`` is the fully reassembled framed message. When provided,
        ``decoder`` reads it directly; otherwise a fresh decoder over the bytes
        is created. The serialized reply is written to ``encoder`` when given,
        else accumulated and returned.
        """
        if decoder is None:
            decoder = avro.io.BinaryDecoder(io.BytesIO(call_request))
        owns_encoder = encoder is None
        if owns_encoder:
            buffer_writer = io.BytesIO()
            encoder = avro.io.BinaryEncoder(buffer_writer)

        if connection.remote_protocol is None:
            remote_protocol = self.process_handshake(decoder, encoder)
            # Handshake failure: the remote could not be identified (e.g. its
            # client hash is unknown and it did not send its protocol). Only
            # the handshake response is written; the client retries with its
            # full protocol definition.
            if remote_protocol is None:
                connection.remote_protocol = None
                if owns_encoder:
                    return buffer_writer.getvalue()
                return None
            connection.remote_protocol = remote_protocol
        else:
            remote_protocol = connection.remote_protocol

        # A framed message may contain only a handshake (an empty message
        # name); in that case the handshake response is the whole reply.
        if self._is_handshake_only(decoder):
            if owns_encoder:
                return buffer_writer.getvalue()
            return None

        self.process_call(remote_protocol, decoder, encoder)
        if owns_encoder:
            return buffer_writer.getvalue()
        return None

    @staticmethod
    def _is_handshake_only(decoder):
        """Return True when the next bytes are an empty request metadata map
        followed by an empty message name, i.e. a handshake-only ping."""
        reader = decoder.reader
        position = reader.tell()
        try:
            is_ping = META_READER.read(decoder) == {} and decoder.read_utf8() == ""
        except avro.errors.AvroException:
            is_ping = False
        reader.seek(position)
        return is_ping

    def process_call(self, remote_protocol, decoder, encoder):
        """Deserialize one call, run the callback once, and serialize a reply.

        A frame whose bytes do not form exactly one complete call (truncated
        parameters, an illegal union branch, trailing bytes, ...) produces a
        standard RPC system error without ever invoking the callback.
        """
        response_metadata = {}
        # Remember where this call's payload starts so a system error can
        # discard any bytes of a partially written success reply.
        payload_start = encoder.writer.tell()
        try:
            # read request using the protocol negotiated on this connection
            META_READER.read(decoder)
            remote_message_name = decoder.read_utf8()

            # get remote and local request schemas so we can do
            # schema resolution (one fine day)
            remote_message = remote_protocol.messages.get(remote_message_name)
            if remote_message is None:
                fail_msg = f"Unknown remote message: {remote_message_name}"
                raise avro.errors.AvroException(fail_msg)
            local_message = self.local_protocol.messages.get(remote_message_name)
            if local_message is None:
                fail_msg = f"Unknown local message: {remote_message_name}"
                raise avro.errors.AvroException(fail_msg)
            writers_schema = remote_message.request
            readers_schema = local_message.request
            request = self.read_request(writers_schema, readers_schema, decoder)

            # The frame must hold exactly one call. Bytes left over mean the
            # framing and the parameters disagree, so treat the whole call as
            # malformed rather than silently consuming data of an unknown
            # second call.
            self._check_end_of_message(decoder)

            # perform server logic exactly once
            error = None
            response = None
            try:
                response = self.invoke(local_message, request)
            except avro.errors.AvroRemoteException as e:
                error = e
            except Exception as e:
                error = avro.errors.AvroRemoteException(str(e))

            # write response using local protocol
            META_WRITER.write(response_metadata, encoder)
            encoder.write_boolean(error is not None)
            if error is None:
                writers_schema = local_message.response
                self.write_response(writers_schema, response, encoder)
            else:
                writers_schema = local_message.errors
                self.write_error(writers_schema, error, encoder)
        except avro.errors.AvroException as e:
            # A system error: malformed framing/parameters, unknown message,
            # etc. Discard any partial reply and write a fresh error response.
            self.write_system_error(encoder, response_metadata, e, payload_start)

    @staticmethod
    def _check_end_of_message(decoder):
        """Raise when parameters do not consume the whole framed message."""
        reader = decoder.reader
        position = reader.tell()
        reader.seek(0, os.SEEK_END)
        end = reader.tell()
        reader.seek(position)
        if position != end:
            raise avro.errors.AvroException(f"Trailing data after request parameters: {end - position} byte(s)")

    @staticmethod
    def write_system_error(encoder, response_metadata, exception, payload_start=None):
        """Serialize a system error as a standard RPC error response.

        When ``payload_start`` is given, the encoder's underlying stream is
        truncated back to that position first, so any bytes of a partially
        written success reply are discarded rather than preceding the error.
        The complete error payload is then written in their place.
        """
        writer = encoder.writer
        if payload_start is not None:
            writer.seek(payload_start)
            writer.truncate()
        error = exception if isinstance(exception, avro.errors.AvroRemoteException) else avro.errors.AvroRemoteException(str(exception))
        error_buffer = io.BytesIO()
        error_encoder = avro.io.BinaryEncoder(error_buffer)
        META_WRITER.write(response_metadata, error_encoder)
        error_encoder.write_boolean(True)
        datum_writer = avro.io.DatumWriter(SYSTEM_ERROR_SCHEMA)
        datum_writer.write(str(error), error_encoder)
        writer.write(error_buffer.getvalue())

    def process_handshake(self, decoder, encoder):
        handshake_request = HANDSHAKE_RESPONDER_READER.read(decoder)
        handshake_response = {}

        # determine the remote protocol
        client_hash = handshake_request.get("clientHash")
        client_protocol = handshake_request.get("clientProtocol")
        remote_protocol = self.get_protocol_cache(client_hash)
        if remote_protocol is None and client_protocol is not None:
            remote_protocol = avro.protocol.parse(client_protocol)
            self.set_protocol_cache(client_hash, remote_protocol)

        # evaluate remote's guess of the local protocol
        server_hash = handshake_request.get("serverHash")
        if self.local_hash == server_hash:
            if remote_protocol is None:
                handshake_response["match"] = "NONE"
            else:
                handshake_response["match"] = "BOTH"
        else:
            if remote_protocol is None:
                handshake_response["match"] = "NONE"
            else:
                handshake_response["match"] = "CLIENT"

        if handshake_response["match"] != "BOTH":
            handshake_response["serverProtocol"] = str(self.local_protocol)
            handshake_response["serverHash"] = self.local_hash

        HANDSHAKE_RESPONDER_WRITER.write(handshake_response, encoder)
        return remote_protocol

    def invoke(self, local_message, request):
        """
        Actual work done by server: cf. handler in thrift.
        """

    def read_request(self, writers_schema, readers_schema, decoder):
        datum_reader = avro.io.DatumReader(writers_schema, readers_schema)
        return datum_reader.read(decoder)

    def write_response(self, writers_schema, response_datum, encoder):
        datum_writer = avro.io.DatumWriter(writers_schema)
        datum_writer.write(response_datum, encoder)

    def write_error(self, writers_schema, error_exception, encoder):
        datum_writer = avro.io.DatumWriter(writers_schema)
        datum_writer.write(str(error_exception), encoder)

    def on_connection_truncated(self, connection, exception):
        """Called when a peer disconnects in the middle of a framed message.

        Override to log or otherwise report the truncation. Only the affected
        connection is closed; every other connection keeps being served. The
        default is to do nothing.
        """

    def on_connection_error(self, connection, exception):
        """Called for an unexpected transport or protocol error on a connection."""


#
# Utility classes
#


class FramedReader:
    """Wrapper around a file-like object to read framed data."""

    def __init__(self, reader):
        self._reader = reader

    # read-only properties
    @property
    def reader(self):
        return self._reader

    def read_framed_message(self):
        message = []
        while True:
            buffer = io.BytesIO()
            buffer_length = self._read_buffer_length()
            if buffer_length == 0:
                return b"".join(message)
            while buffer.tell() < buffer_length:
                chunk = self.reader.read(buffer_length - buffer.tell())
                if chunk == b"":
                    raise avro.errors.MessageTruncatedException("Reader read 0 bytes before buffer was complete.")
                buffer.write(chunk)
            message.append(buffer.getvalue())

    def _read_buffer_length(self):
        read = self.reader.read(BUFFER_HEADER_LENGTH)
        if read == b"":
            raise avro.errors.ConnectionClosedException("Reader read 0 bytes.")
        if len(read) != BUFFER_HEADER_LENGTH:
            raise avro.errors.MessageTruncatedException(
                f"Read {len(read)} bytes of a {BUFFER_HEADER_LENGTH}-byte buffer length header."
            )
        return BIG_ENDIAN_INT_STRUCT.unpack(read)[0]


class SpooledMessageReader:
    """Read Avro-framed messages from a blocking stream without buffering
    several full messages in memory.

    A message consists of one or more ``[4-byte big-endian length][bytes]``
    buffers terminated by a zero-length buffer. Buffers arrive in arbitrary
    TCP reads and may span multiple reads; each complete message is reassembled
    into a single seekable file-like object.

    Bodies larger than ``spool_size`` are transparently rolled to a temporary
    file so that many connections holding large, not-yet-completed messages do
    not grow the process resident memory. Reading a completed message never
    copies it into one contiguous byte string.

    A clean end of stream while waiting for the next message raises
    :class:`avro.errors.ConnectionClosedException`. End of stream in the middle
    of a length header or a buffer body raises
    :class:`avro.errors.MessageTruncatedException`, since that message can never
    be completed.
    """

    def __init__(self, reader, spool_size=1024 * 1024, dir=None):
        self._reader = reader
        self._spool_size = spool_size
        self._dir = dir

    @property
    def reader(self):
        return self._reader

    def read_message(self):
        """Reassemble one complete framed message.

        Returns a seekable file-like object positioned at the start; the caller
        is responsible for closing it.
        """
        message = tempfile.SpooledTemporaryFile(max_size=self._spool_size, dir=self._dir)
        try:
            while True:
                header = self._reader.read(BUFFER_HEADER_LENGTH)
                if header == b"":
                    # No message was in progress: an orderly shutdown.
                    raise avro.errors.ConnectionClosedException("Reader read 0 bytes.")
                if len(header) != BUFFER_HEADER_LENGTH:
                    raise avro.errors.MessageTruncatedException(
                        f"Read {len(header)} bytes of a {BUFFER_HEADER_LENGTH}-byte buffer length header."
                    )
                buffer_length = BIG_ENDIAN_INT_STRUCT.unpack(header)[0]
                if buffer_length == 0:
                    message.seek(0)
                    return message
                remaining = buffer_length
                while remaining:
                    chunk = self.reader.read(min(READ_CHUNK_SIZE, remaining))
                    if chunk == b"":
                        raise avro.errors.MessageTruncatedException(
                            f"Stream ended with {remaining} of {buffer_length} buffer bytes unread."
                        )
                    message.write(chunk)
                    remaining -= len(chunk)
        except BaseException:
            message.close()
            raise


class FramedWriter:
    """Wrapper around a file-like object to write framed data."""

    def __init__(self, writer):
        self._writer = writer

    # read-only properties
    @property
    def writer(self):
        return self._writer

    def write_framed_message(self, message):
        message_length = len(message)
        total_bytes_sent = 0
        while message_length - total_bytes_sent > 0:
            if message_length - total_bytes_sent > BUFFER_SIZE:
                buffer_length = BUFFER_SIZE
            else:
                buffer_length = message_length - total_bytes_sent
            self.write_buffer(message[total_bytes_sent : (total_bytes_sent + buffer_length)])
            total_bytes_sent += buffer_length
        # A message is always terminated by a zero-length buffer.
        self.write_buffer_length(0)

    def write_buffer(self, chunk):
        buffer_length = len(chunk)
        self.write_buffer_length(buffer_length)
        self.writer.write(chunk)

    def write_buffer_length(self, n):
        self.writer.write(BIG_ENDIAN_INT_STRUCT.pack(n))


#
# Transceiver Implementations
#


class HTTPTransceiver:
    """
    A simple HTTP-based transceiver implementation.
    Useful for clients but not for servers
    """

    def __init__(self, host, port, req_resource="/"):
        self.req_resource = req_resource
        self.conn = http.client.HTTPConnection(host, port)
        self.conn.connect()
        self.remote_name = self.conn.sock.getsockname()

    def transceive(self, request):
        self.write_framed_message(request)
        result = self.read_framed_message()
        return result

    def read_framed_message(self):
        response = self.conn.getresponse()
        response_reader = FramedReader(response)
        framed_message = response_reader.read_framed_message()
        response.read()  # ensure we're ready for subsequent requests
        return framed_message

    def write_framed_message(self, message):
        req_method = "POST"
        req_headers = {"Content-Type": "avro/binary"}

        req_body_buffer = FramedWriter(io.BytesIO())
        req_body_buffer.write_framed_message(message)
        req_body = req_body_buffer.writer.getvalue()

        self.conn.request(req_method, self.req_resource, req_body, req_headers)

    def close(self):
        self.conn.close()


#
# Socket Transceiver Implementation
#


class SocketTransceiver:
    """An Avro transceiver over a single persistent TCP connection.

    Uses the standard Avro buffer framing and the stateful Avro handshake. It is
    suitable for the client side of a connection-based server (see
    :class:`AvroSocketServer`): many calls can be issued over the same
    connection, one at a time, with the handshake exchanged only on the first
    exchange.
    """

    def __init__(self, host_or_sock, port=None, timeout=None):
        if isinstance(host_or_sock, socket.socket):
            self.sock = host_or_sock
        else:
            self.sock = socket.create_connection((host_or_sock, port), timeout=timeout)
        # A socket's makefile object gives blocking, boundary-free reads.
        self._reader = self.sock.makefile("rb")
        self._writer = self.sock.makefile("wb")
        self._framed_reader = FramedReader(self._reader)
        self.remote_name = self.sock.getsockname()
        # Connection handshake state, mirroring the Java transceiver: once a
        # handshake succeeds, neither side sends another handshake on this
        # connection, and each side remembers the other's protocol.
        self.connected = False
        self.remote = None

    def transceive(self, message):
        """Send one framed message and return the matching framed reply."""
        self.write_framed_message(message)
        return self.read_framed_message()

    def write_framed_message(self, message):
        framed = FramedWriter(self._writer)
        framed.write_framed_message(message)
        self._writer.flush()

    def read_framed_message(self):
        return self._framed_reader.read_framed_message()

    def is_connected(self):
        return self.connected

    def set_remote(self, remote_protocol):
        self.connected = True
        self.remote = remote_protocol

    def close(self):
        for stream in (self._reader, self._writer):
            try:
                stream.close()
            except OSError:
                pass
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False


class SocketRequestor(BaseRequestor):
    """A requestor for persistent, connection-based transceivers.

    Unlike the stateless :class:`Requestor` (used over HTTP), this only writes
    the Avro handshake while the transceiver reports that the connection has
    not negotiated protocols yet. After a successful handshake every call on
    the connection is framed with just the request metadata, message name and
    parameters.
    """

    def request(self, message_name, request_datum):
        transceiver = self.transceiver
        buffer_writer = io.BytesIO()
        buffer_encoder = avro.io.BinaryEncoder(buffer_writer)
        if not transceiver.is_connected():
            self.write_handshake_request(buffer_encoder)
        self.write_call_request(message_name, request_datum, buffer_encoder)
        call_request = buffer_writer.getvalue()
        return self.issue_request(call_request, message_name, request_datum)

    def issue_request(self, call_request, message_name, request_datum):
        transceiver = self.transceiver
        call_response = transceiver.transceive(call_request)
        buffer_decoder = avro.io.BinaryDecoder(io.BytesIO(call_response))
        if transceiver.is_connected():
            # Handshake was already done: the reply is a bare call response.
            return self.read_call_response(message_name, buffer_decoder)

        handshake_ok = self.read_handshake_response(buffer_decoder)
        if handshake_ok:
            transceiver.set_remote(self.remote_protocol)
            return self.read_call_response(message_name, buffer_decoder)
        # match == NONE: the server needs our full protocol; request() will
        # resend with the handshake (send_protocol is now True).
        return self.request(message_name, request_datum)


#
# Socket Server Implementation
#


class ServerConnection:
    """The server-side state of one accepted TCP connection.

    Holds the protocol negotiated on this connection so that concurrent
    clients using different, mutually compatible protocol versions are each
    interpreted with their own writer's schemas.
    """

    def __init__(self, sock, client_address, responder, spool_size, spool_dir, callback_gate=None):
        self.sock = sock
        self.client_address = client_address
        self.responder = responder
        self.spool_size = spool_size
        self.spool_dir = spool_dir
        # When provided, only this many connections decode their parameters and
        # run the application callback at once. Completed-but-parked frames
        # remain spooled on disk, so a large attachment is only resident for
        # the call being handled.
        self.callback_gate = callback_gate
        self._reader = sock.makefile("rb")
        self._writer = sock.makefile("wb")
        self.message_reader = SpooledMessageReader(self._reader, spool_size=spool_size, dir=spool_dir)
        self.remote_protocol = None
        self._closed = False

    def serve(self):
        """Process framed messages until the peer closes or truncates one."""
        try:
            while True:
                message = self.message_reader.read_message()
                try:
                    if self.callback_gate is None:
                        self._handle_message(message)
                    else:
                        # Hold the gate for the whole decode/callback/encode so
                        # the large, spooled attachments of parked connections
                        # are never resident in several connections at once.
                        with self.callback_gate:
                            self._handle_message(message)
                finally:
                    message.close()
        except avro.errors.ConnectionClosedException:
            # Orderly close while waiting for the next message.
            pass
        except avro.errors.MessageTruncatedException as e:
            # A frame whose header or body did not arrive: the connection is
            # unusable, but other connections keep running.
            self.responder.on_connection_truncated(self, e)
        except (OSError, avro.errors.AvroException) as e:
            self.responder.on_connection_error(self, e)
        finally:
            self.close()

    def _handle_message(self, message):
        # The reply is spooled too, so a large response never forces a large
        # resident allocation. Small replies stay in memory until flushed.
        reply = tempfile.SpooledTemporaryFile(max_size=self.spool_size, dir=self.spool_dir)
        try:
            decoder = avro.io.BinaryDecoder(message)
            encoder = avro.io.BinaryEncoder(reply)
            self.responder.respond_connection(self, message, decoder=decoder, encoder=encoder)
            reply.seek(0)
            self._write_framed(reply)
        finally:
            reply.close()

    def _write_framed(self, fileobj):
        framed = FramedWriter(self._writer)
        while True:
            chunk = fileobj.read(BUFFER_SIZE)
            if not chunk:
                break
            framed.write_buffer(chunk)
        framed.write_buffer_length(0)
        self._writer.flush()

    def close(self):
        if self._closed:
            return
        self._closed = True
        for stream in (self._reader, self._writer):
            try:
                stream.close()
            except OSError:
                pass
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class AvroSocketServer:
    """A connection-based Avro RPC server.

    Accepts long-lived TCP connections from Avro clients and, on each
    connection, performs the stateful Avro handshake and then serves repeated
    framed RPC calls. Each connection is handled on its own thread and keeps
    its own negotiated protocol, so devices speaking different but compatible
    versions of the application protocol may connect simultaneously.

    Applications supply a :class:`Responder` whose ``invoke`` implements the
    protocol's messages. Framed messages are reassembled per connection with
    bodies above ``spool_size`` rolled to temporary files, keeping resident
    memory flat even when many connections hold large in-flight requests.

    Override :meth:`Responder.on_connection_truncated` to be told when a peer
    vanishes in the middle of a frame.

    Typical use::

        server = AvroSocketServer(("localhost", 0), responder)
        server.serve_forever()      # typically on its own thread
        ...
        server.close()
    """

    def __init__(self, server_address, responder, spool_size=1024 * 1024, spool_dir=None, backlog=None, callback_concurrency=1):
        """Create and bind the listening socket.

        :param spool_size: reassembled frames (and replies) larger than this
            many bytes are rolled to temporary files instead of remaining
            resident.
        :param spool_dir: directory for the temporary spool files; defaults to
            the operating system temporary directory.
        :param callback_concurrency: maximum number of connections that may
            decode request parameters and run the application callback at the
            same time. The default of 1 serializes the large, fully buffered
            calls so their decoded payloads never coexist in resident memory;
            connections still read and spool their frames concurrently. Set to
            ``None`` to remove the limit.
        """
        _configure_glibc_heap()
        self.responder = responder
        self.spool_size = spool_size
        self.spool_dir = spool_dir
        self.callback_gate = None if callback_concurrency is None else threading.BoundedSemaphore(callback_concurrency)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(server_address)
        self.socket.listen(socket.SOMAXCONN if backlog is None else backlog)
        self.server_address = self.socket.getsockname()
        self._is_serving = False
        self._stop = threading.Event()
        self._threads = []
        self._threads_lock = threading.Lock()

    @property
    def port(self):
        return self.server_address[1]

    def serve_forever(self, poll_interval=0.5):
        """Accept and serve connections until :meth:`shutdown` or :meth:`close`."""
        self._is_serving = True
        self._stop.clear()
        try:
            while not self._stop.is_set():
                try:
                    readable, _, _ = select.select([self.socket], [], [], poll_interval)
                except (InterruptedError, OSError):
                    continue
                if not readable:
                    continue
                try:
                    request, client_address = self.socket.accept()
                except OSError:
                    # The listening socket was closed while we were selecting.
                    break
                self._start_connection(request, client_address)
        finally:
            self._is_serving = False

    def _start_connection(self, request, client_address):
        connection = ServerConnection(
            request, client_address, self.responder, self.spool_size, self.spool_dir, self.callback_gate
        )
        thread = threading.Thread(
            target=self._run_connection,
            args=(connection,),
            name=f"Avro connection {client_address}",
            daemon=True,
        )
        thread.start()
        with self._threads_lock:
            self._threads.append(thread)

    def _run_connection(self, connection):
        try:
            connection.serve()
        finally:
            with self._threads_lock:
                self._threads = [t for t in self._threads if t.is_alive()]

    def shutdown(self):
        """Signal :meth:`serve_forever` to stop accepting and wait for it."""
        self._stop.set()
        if self._is_serving:
            self._wait_until(lambda: not self._is_serving)

    @staticmethod
    def _wait_until(predicate, timeout=10):
        deadline = time.monotonic() + timeout
        while predicate() and time.monotonic() < deadline:
            time.sleep(0.01)

    def server_close(self):
        """Close the listening socket."""
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.socket.close()

    def close(self):
        """Stop accepting, close the listening socket, and join worker threads."""
        self.shutdown()
        self.server_close()
        with self._threads_lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=5)

