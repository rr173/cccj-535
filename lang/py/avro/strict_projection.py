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
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Strict, streaming top-level-field projection for Avro object containers.

The ordinary Python :class:`avro.io.DatumReader` can project a record by name,
but its fast path for a size-declared array/map block skips the whole block by
byte count.  That means a malformed union branch (or any other illegal value)
inside such a block is not inspected.  This module implements a separate
forward-only archiving entry point:

* every byte of every source block is traversed according to the writer schema,
  including fields that are not retained;
* retained top-level fields are copied byte-for-byte into a new, standard Avro
  object container with the same field types and source order;
* a failed source block is spooled only to a temporary file and is never written
  to the archive;
* block-level corruption is reported with the one-based source block number and
  a stable error category;
* a block whose declared boundary and sync marker are still readable does not
  prevent later valid blocks from being archived;
* decompressed payloads and large binary values are streamed in fixed-size
  chunks, so a roughly 96 MiB expanded block does not need a 96 MiB heap buffer.

The public entry point is :func:`project_container`.  The command line is
available as ``python -m avro.strict_projection``.
"""

from __future__ import annotations

import codecs
import dataclasses
import io
import json
import os
import tempfile
import zlib
from pathlib import Path
from typing import (
    Any,
    BinaryIO,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Union,
)

import avro.schema
from avro.name import Names

MAGIC = b"Obj\x01"
MAGIC_SIZE = len(MAGIC)
SYNC_SIZE = 16
SCHEMA_METADATA_KEY = "avro.schema"
CODEC_METADATA_KEY = "avro.codec"
SUPPORTED_INPUT_CODECS = ("null", "deflate")
SUPPORTED_OUTPUT_CODECS = ("null", "deflate")

READ_CHUNK_SIZE = 64 * 1024
COPY_CHUNK_SIZE = 64 * 1024
DEFAULT_MAX_COLLECTION_ITEMS = 10_000_000
DEFAULT_MAX_BLOCK_RECORDS = 10_000_000
STRUCTURAL_COLLECTION_LIMIT = (1 << 31) - 1 - 8

# Stable machine-readable categories.  The names are part of the report schema.
CATEGORY_INVALID_PROJECTION = "invalid_projection"
CATEGORY_INVALID_CONTAINER_HEADER = "invalid_container_header"
CATEGORY_UNSUPPORTED_CODEC = "unsupported_codec"
CATEGORY_INVALID_BLOCK_HEADER = "invalid_block_header"
CATEGORY_BLOCK_TRUNCATED = "block_truncated"
CATEGORY_SYNC_MISMATCH = "sync_mismatch"
CATEGORY_DECOMPRESSION = "decompression_error"
CATEGORY_FIELD_ENCODING = "field_encoding_error"
CATEGORY_BLOCK_SIZE_MISMATCH = "block_size_mismatch"
CATEGORY_RECORD_COUNT_MISMATCH = "record_count_mismatch"
CATEGORY_COLLECTION_LIMIT = "collection_limit_exceeded"
CATEGORY_BLOCK_RECORD_LIMIT = "block_record_limit_exceeded"
CATEGORY_OUTPUT_ERROR = "output_error"

STATUS_ACCEPTED = "accepted"
STATUS_REJECTED = "rejected"

PathLike = Union[str, os.PathLike[str]]
BinarySource = Union[BinaryIO, PathLike, bytes, bytearray]
BinaryDestination = Union[BinaryIO, PathLike]


class StrictProjectionError(Exception):
    """Base class for errors raised by the strict projection entry point."""


class ProjectionConfigurationError(StrictProjectionError):
    """The requested projection or output configuration is invalid."""


class _UnexpectedEnd(Exception):
    """An internal signal that a forward-only source reached EOF early."""

    def __init__(self, wanted: int, got: int = 0, *, clean_at_boundary: bool = False) -> None:
        super().__init__(f"unexpected end of input: wanted {wanted}, got {got}")
        self.wanted = wanted
        self.got = got
        self.clean_at_boundary = clean_at_boundary


class _VarintError(Exception):
    """A varint is overlong or outside the 64-bit Avro range."""


class _BlockFailure(Exception):
    """A source block is structurally or semantically invalid."""

    def __init__(
        self,
        category: str,
        message: str,
        *,
        location: str = "",
        truncated: bool = False,
    ) -> None:
        super().__init__(message)
        self.category = category
        self.message = message
        self.location = location
        self.truncated = truncated


class _TerminalFramingFailure(StrictProjectionError):
    """Container framing cannot be recovered and later blocks cannot be trusted."""

    def __init__(self, category: str, message: str) -> None:
        super().__init__(message)
        self.category = category
        self.message = message


@dataclasses.dataclass(frozen=True)
class BlockDisposition:
    """Disposition of one one-based source data block."""

    index: int
    status: str
    declared_records: int
    accepted_records: int
    codec: str
    compressed_size: int
    output_bytes: int = 0
    decompressed_bytes: Optional[int] = None
    sync_valid: Optional[bool] = None
    error_category: Optional[str] = None
    error_message: Optional[str] = None
    location: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        data = dataclasses.asdict(self)
        # Stable aliases for callers that use the shorter generic report keys.
        data["category"] = self.error_category
        data["error_code"] = self.error_category
        data["error"] = self.error_category
        return data


@dataclasses.dataclass
class ProjectionResult:
    """The archive output metadata and every source-block disposition."""

    input_codec: str
    output_codec: str
    fields: tuple[str, ...]
    projected_schema: dict[str, Any]
    blocks: list[BlockDisposition] = dataclasses.field(default_factory=list)
    terminal_error: Optional[dict[str, Any]] = None
    completed: bool = False
    source_sync_marker_hex: Optional[str] = None
    output_sync_marker_hex: Optional[str] = None

    @property
    def accepted_block_count(self) -> int:
        return sum(1 for block in self.blocks if block.status == STATUS_ACCEPTED)

    @property
    def rejected_block_count(self) -> int:
        return sum(1 for block in self.blocks if block.status == STATUS_REJECTED)

    @property
    def accepted_record_count(self) -> int:
        return sum(block.accepted_records for block in self.blocks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.terminal_error is None,
            "completed": self.completed,
            "input_codec": self.input_codec,
            "output_codec": self.output_codec,
            "fields": list(self.fields),
            "projected_schema": self.projected_schema,
            "source_sync_marker": self.source_sync_marker_hex,
            "output_sync_marker": self.output_sync_marker_hex,
            "summary": {
                "blocks_total": len(self.blocks),
                "blocks_accepted": self.accepted_block_count,
                "blocks_rejected": self.rejected_block_count,
                "records_accepted": self.accepted_record_count,
                "terminal_error": self.terminal_error,
            },
            "blocks": [block.to_dict() for block in self.blocks],
            "terminal_error": self.terminal_error,
        }

    def to_json(self, indent: Optional[int] = 2) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent, sort_keys=False)


# ---------------------------------------------------------------------------
# Low-level forward-only binary helpers
# ---------------------------------------------------------------------------


def _read_some(reader: BinaryIO, size: int) -> bytes:
    if size <= 0:
        return b""
    try:
        chunk: Any = reader.read(size)
    except OSError as exc:
        raise _TerminalFramingFailure(CATEGORY_BLOCK_TRUNCATED, f"read failed: {exc}") from exc
    if chunk is None:
        return b""
    if not isinstance(chunk, bytes):
        raise StrictProjectionError("binary input returned non-bytes data")
    return chunk


class _ForwardInput:
    """A forward-only reader with exact reads and Avro varint decoding."""

    def __init__(self, reader: BinaryIO) -> None:
        self.reader = reader
        self.bytes_read = 0

    def read_some(self, size: int) -> bytes:
        chunk = _read_some(self.reader, size)
        self.bytes_read += len(chunk)
        return chunk

    def read_exact(self, size: int) -> bytes:
        if size < 0:
            raise ValueError(f"cannot read negative length {size}")
        if size == 0:
            return b""
        pieces: list[bytes] = []
        remaining = size
        while remaining:
            chunk = self.read_some(remaining)
            if not chunk:
                raise _UnexpectedEnd(size, size - remaining)
            pieces.append(chunk)
            remaining -= len(chunk)
        return b"".join(pieces)

    def read_unsigned_varint(self) -> int:
        """Read an unsigned LEB128 value, enforcing the 64-bit Avro limit."""
        value = 0
        shift = 0
        for byte_index in range(10):
            try:
                byte = self.read_exact(1)[0]
            except _UnexpectedEnd as exc:
                # The first byte of a new block header is the normal EOF point.
                if byte_index == 0 and exc.got == 0:
                    raise
                raise _VarintError("truncated varint") from exc
            if byte_index == 9:
                if byte & 0x80:
                    raise _VarintError("varint is too long")
                if byte & 0x7E:
                    raise _VarintError("varint exceeds 64-bit range")
            value |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return value
            shift += 7
        raise _VarintError("varint is too long")


def zigzag_decode(value: int) -> int:
    return (value >> 1) ^ -(value & 1)


def zigzag_encode(value: int) -> int:
    return (value << 1) ^ (value >> 63)


def write_long(writer: BinaryIO, value: int) -> None:
    """Write an Avro long using zig-zag LEB128."""
    if value < -(1 << 63) or value > (1 << 63) - 1:
        raise StrictProjectionError(f"Avro long out of range: {value}")
    unsigned = zigzag_encode(value)
    while unsigned & ~0x7F:
        writer.write(bytes([(unsigned & 0x7F) | 0x80]))
        unsigned >>= 7
    writer.write(bytes([unsigned & 0x7F]))


def write_binary_string(writer: BinaryIO, value: bytes) -> None:
    write_long(writer, len(value))
    writer.write(value)


# ---------------------------------------------------------------------------
# Container header
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class _ContainerHeader:
    schema_text: str
    codec: str
    sync_marker: bytes
    metadata: Mapping[str, bytes]


def _read_container_header(source: _ForwardInput) -> _ContainerHeader:
    try:
        magic = source.read_exact(MAGIC_SIZE)
    except _UnexpectedEnd as exc:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, f"container header is truncated: {exc}") from exc
    if magic != MAGIC:
        raise _TerminalFramingFailure(
            CATEGORY_INVALID_CONTAINER_HEADER,
            f"invalid Avro object container magic {magic!r}; expected {MAGIC!r}",
        )

    metadata: dict[str, bytes] = {}
    while True:
        try:
            count = zigzag_decode(source.read_unsigned_varint())
        except _UnexpectedEnd as exc:
            raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "truncated metadata map block count") from exc
        except _VarintError as exc:
            raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, f"invalid metadata map count: {exc}") from exc
        if count == 0:
            break
        if count < 0:
            raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "negative metadata map block count")
        for _ in range(count):
            try:
                key_length = zigzag_decode(source.read_unsigned_varint())
                key_bytes = source.read_exact(key_length)
                value_length = zigzag_decode(source.read_unsigned_varint())
                value = source.read_exact(value_length)
            except (_UnexpectedEnd, _VarintError, ValueError) as exc:
                raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, f"invalid container metadata: {exc}") from exc
            try:
                key = key_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "metadata key is not UTF-8") from exc
            metadata[key] = value

    try:
        sync_marker = source.read_exact(SYNC_SIZE)
    except _UnexpectedEnd as exc:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "truncated header sync marker") from exc

    schema_bytes = metadata.get(SCHEMA_METADATA_KEY)
    if schema_bytes is None:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "container header lacks avro.schema metadata")
    try:
        schema_text = schema_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, "avro.schema metadata is not UTF-8 JSON") from exc

    codec_bytes = metadata.get(CODEC_METADATA_KEY, b"null")
    try:
        codec = codec_bytes.decode("ascii")
    except UnicodeDecodeError as exc:
        raise _TerminalFramingFailure(CATEGORY_UNSUPPORTED_CODEC, f"codec name is not ASCII: {codec_bytes!r}") from exc
    if codec not in SUPPORTED_INPUT_CODECS:
        raise _TerminalFramingFailure(
            CATEGORY_UNSUPPORTED_CODEC,
            f"unsupported input codec {codec!r}; only null and deflate are accepted",
        )

    return _ContainerHeader(schema_text, codec, sync_marker, metadata)


def _write_container_header(
    output: BinaryIO,
    projected_schema_text: str,
    output_codec: str,
    source_metadata: Mapping[str, bytes],
    sync_marker: bytes,
) -> None:
    output.write(MAGIC)
    metadata = dict(source_metadata)
    metadata[SCHEMA_METADATA_KEY] = projected_schema_text.encode("utf-8")
    metadata[CODEC_METADATA_KEY] = output_codec.encode("ascii")

    # Deterministic map ordering is not required by Avro but makes archives and
    # reports easier to inspect.  The header map itself is a normal Avro map.
    items = sorted(metadata.items(), key=lambda item: item[0].encode("utf-8"))
    write_long(output, len(items))
    for key, value in items:
        key_bytes = key.encode("utf-8")
        write_binary_string(output, key_bytes)
        write_binary_string(output, value)
    write_long(output, 0)
    output.write(sync_marker)
    output.flush()


# ---------------------------------------------------------------------------
# Schema projection
# ---------------------------------------------------------------------------


def _normalize_fields(fields: Iterable[str]) -> tuple[str, ...]:
    if isinstance(fields, str):
        fields = (fields,)
    try:
        raw_fields = tuple(fields)
    except TypeError as exc:
        raise ProjectionConfigurationError("fields must be an iterable of field names") from exc
    normalized: list[str] = []
    for field in raw_fields:
        if not isinstance(field, str) or not field:
            raise ProjectionConfigurationError("projected field names must be non-empty strings")
        if field not in normalized:
            normalized.append(field)
    if not normalized:
        raise ProjectionConfigurationError("at least one top-level field must be retained")
    return tuple(normalized)


def _build_projected_schema(
    source_schema_text: str, requested_fields: Sequence[str]
) -> tuple[dict[str, Any], str, avro.schema.RecordSchema, tuple[avro.schema.Field, ...]]:
    try:
        raw_schema = json.loads(source_schema_text)
    except json.JSONDecodeError as exc:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, f"avro.schema is not valid JSON: {exc}") from exc

    try:
        source_schema = avro.schema.parse(source_schema_text)
    except avro.errors.SchemaParseException as exc:
        raise _TerminalFramingFailure(CATEGORY_INVALID_CONTAINER_HEADER, f"source Avro schema is invalid: {exc}") from exc

    if not isinstance(source_schema, avro.schema.RecordSchema) or source_schema.type != "record":
        raise _TerminalFramingFailure(
            CATEGORY_INVALID_CONTAINER_HEADER,
            "top-level Avro schema must be a named record",
        )

    fields_by_name = source_schema.fields_dict
    missing = [name for name in requested_fields if name not in fields_by_name]
    if missing:
        raise ProjectionConfigurationError(f"requested top-level field(s) not present in source record: {', '.join(missing)}")

    requested_set = set(requested_fields)
    selected_fields = tuple(field for field in source_schema.fields if field.name in requested_set)
    selected_names = tuple(field.name for field in selected_fields)

    # Prefer the original JSON field entries unchanged.  This preserves every
    # original type property and the source field order.  If filtering removes
    # a named definition referenced by a retained field, reserialize the parsed
    # selected Field objects through one shared Name table so the archive schema
    # remains self-contained.
    projected_raw: dict[str, Any]
    if isinstance(raw_schema, dict) and isinstance(raw_schema.get("fields"), list):
        original_entries = [entry for entry in raw_schema["fields"] if isinstance(entry, Mapping) and entry.get("name") in requested_set]
        if [entry.get("name") for entry in original_entries] == list(selected_names):
            candidate = dict(raw_schema)
            candidate["fields"] = original_entries
            candidate_text = json.dumps(candidate, ensure_ascii=False, separators=(",", ":"))
            try:
                parsed_candidate = avro.schema.parse(candidate_text)
                if (
                    isinstance(parsed_candidate, avro.schema.RecordSchema)
                    and tuple(field.name for field in parsed_candidate.fields) == selected_names
                ):
                    projected_raw = candidate
                    return projected_raw, candidate_text, source_schema, selected_fields
            except avro.errors.SchemaParseException:
                pass

    names = Names()
    projected_field_json = [field.to_json(names) for field in selected_fields]
    projected_raw = dict(raw_schema if isinstance(raw_schema, Mapping) else {})
    projected_raw["type"] = "record"
    projected_raw["fields"] = projected_field_json
    projected_text = json.dumps(projected_raw, ensure_ascii=False, separators=(",", ":"))

    try:
        projected_schema = avro.schema.parse(projected_text)
    except avro.errors.SchemaParseException as exc:
        raise ProjectionConfigurationError(f"could not build a valid projected schema: {exc}") from exc
    if not isinstance(projected_schema, avro.schema.RecordSchema):
        raise ProjectionConfigurationError("projected schema is not a record")
    if tuple(field.name for field in projected_schema.fields) != selected_names:
        raise ProjectionConfigurationError("projected field order/names changed unexpectedly")

    return projected_raw, projected_text, source_schema, selected_fields


# ---------------------------------------------------------------------------
# Streaming decompressed-block reader
# ---------------------------------------------------------------------------


class _BlockPayload:
    """Pull decompressed bytes for one framed source block.

    The compressed block has a declared on-wire length.  This object never
    reads more than that length from the source and never accumulates the whole
    expanded block.
    """

    def __init__(
        self,
        source: _ForwardInput,
        codec: str,
        compressed_size: int,
        chunk_size: int = READ_CHUNK_SIZE,
    ) -> None:
        self.source = source
        self.codec = codec
        self.compressed_size = compressed_size
        self.compressed_remaining = compressed_size
        self.chunk_size = chunk_size
        self.decompressor: Any = zlib.decompressobj(-zlib.MAX_WBITS) if codec == "deflate" else None
        self._pending_input = b""
        self._output_finished = False
        self.decompressor_eof = False

    @property
    def exhausted(self) -> bool:
        """True when the payload provider has no more decompressed output."""
        return self._output_finished

    def pull(self, max_output: int = COPY_CHUNK_SIZE) -> bytes:
        if self._output_finished:
            return b""
        if self.codec == "null":
            wanted = min(max_output, self.compressed_remaining)
            if wanted <= 0:
                self._output_finished = True
                return b""
            chunk = self.source.read_some(wanted)
            if not chunk:
                raise _UnexpectedEnd(wanted, 0)
            self.compressed_remaining -= len(chunk)
            if self.compressed_remaining == 0:
                # The caller may still have bytes in its reader buffer; only
                # mark the payload source exhausted after this chunk is consumed.
                self._output_finished = True
            return chunk

        assert self.decompressor is not None
        if not self._pending_input:
            wanted = min(self.chunk_size, self.compressed_remaining)
            if wanted <= 0:
                try:
                    tail: bytes = self.decompressor.flush(max_output)
                except zlib.error as exc:
                    raise _BlockFailure(CATEGORY_DECOMPRESSION, f"corrupt deflate stream at flush: {exc}") from exc
                self._output_finished = True
                self.decompressor_eof = self.decompressor.eof
                return tail
            data = self.source.read_some(wanted)
            if not data:
                raise _UnexpectedEnd(wanted, 0)
            self.compressed_remaining -= len(data)
            self._pending_input = data

        try:
            produced: bytes = self.decompressor.decompress(self._pending_input, max_output)
        except zlib.error as exc:
            raise _BlockFailure(CATEGORY_DECOMPRESSION, f"corrupt deflate stream: {exc}") from exc
        self._pending_input = self.decompressor.unconsumed_tail
        if self.decompressor.eof:
            self.decompressor_eof = True
            try:
                tail = self.decompressor.flush(max(0, max_output - len(produced)))
            except zlib.error as exc:
                raise _BlockFailure(CATEGORY_DECOMPRESSION, f"corrupt deflate stream at flush: {exc}") from exc
            produced += tail
            self._output_finished = True
        return produced

    def drain_source(self) -> None:
        """Consume all not-yet-read declared compressed bytes after failure."""
        while self.compressed_remaining > 0:
            chunk = self.source.read_some(min(self.chunk_size, self.compressed_remaining))
            if not chunk:
                raise _UnexpectedEnd(self.compressed_remaining, 0)
            self.compressed_remaining -= len(chunk)


class _BlockByteReader:
    """Small bounded buffer around a streaming decompressed payload."""

    def __init__(self, payload: _BlockPayload, chunk_size: int = COPY_CHUNK_SIZE) -> None:
        self.payload = payload
        self.chunk_size = chunk_size
        self._buffer = bytearray()
        self._position = 0
        self.consumed_bytes = 0
        self.produced_bytes = 0

    def _compact(self) -> None:
        if self._position:
            del self._buffer[: self._position]
            self._position = 0

    def _fill(self) -> bool:
        self._compact()
        # A decompressor can consume a tiny/short input chunk and return no
        # output yet.  Keep pulling until a chunk is available or the payload
        # provider reaches its end; an empty pull is not itself EOF.
        while True:
            chunk = self.payload.pull(self.chunk_size)
            if chunk:
                self._buffer.extend(chunk)
                self.produced_bytes += len(chunk)
                return True
            if self.payload.exhausted:
                return False

    def read_byte(self, *, location: str = "") -> int:
        while self._position >= len(self._buffer):
            if not self._fill():
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    "unexpected end while reading Avro value",
                    location=location,
                    truncated=True,
                )
        byte = self._buffer[self._position]
        self._position += 1
        self.consumed_bytes += 1
        return byte

    def read_exact(self, size: int, *, location: str = "") -> bytes:
        if size < 0:
            raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"negative read length {size}", location=location)
        output = bytearray()
        while len(output) < size:
            available = len(self._buffer) - self._position
            if available:
                take = min(size - len(output), available)
                output.extend(self._buffer[self._position : self._position + take])
                self._position += take
                self.consumed_bytes += take
            elif not self._fill():
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    f"expected {size} bytes but reached end of block payload",
                    location=location,
                    truncated=True,
                )
        return bytes(output)

    def transfer(self, size: int, write_chunk: Callable[[bytes], None], *, location: str = "") -> None:
        if size < 0:
            raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"negative payload length {size}", location=location)
        remaining = size
        while remaining:
            if self._position >= len(self._buffer):
                if not self._fill():
                    raise _BlockFailure(
                        CATEGORY_FIELD_ENCODING,
                        f"declared {size}-byte payload is truncated",
                        location=location,
                        truncated=True,
                    )
            available = len(self._buffer) - self._position
            take = min(remaining, available)
            chunk = bytes(self._buffer[self._position : self._position + take])
            self._position += take
            self.consumed_bytes += take
            remaining -= take
            write_chunk(chunk)
            if self._position >= self.chunk_size:
                self._compact()

    def read_varint(self, *, location: str = "") -> tuple[int, bytes]:
        raw = bytearray()
        value = 0
        shift = 0
        for index in range(10):
            byte = self.read_byte(location=location)
            raw.append(byte)
            if index == 9:
                if byte & 0x80:
                    raise _BlockFailure(CATEGORY_FIELD_ENCODING, "Avro varint is overlong", location=location)
                if byte & 0x7E:
                    raise _BlockFailure(CATEGORY_FIELD_ENCODING, "Avro varint exceeds 64-bit range", location=location)
            value |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return zigzag_decode(value), bytes(raw)
            shift += 7
        raise _BlockFailure(CATEGORY_FIELD_ENCODING, "Avro varint is too long", location=location)

    def finish(self) -> None:
        """Ensure exactly one complete block payload was consumed."""
        if self._position < len(self._buffer):
            trailing = len(self._buffer) - self._position
            raise _BlockFailure(
                CATEGORY_RECORD_COUNT_MISMATCH,
                f"{trailing} decompressed byte(s) remain after the declared records",
            )
        extra = 0
        while not self.payload.exhausted:
            chunk = self.payload.pull(self.chunk_size)
            if chunk:
                extra += len(chunk)
        if extra:
            raise _BlockFailure(
                CATEGORY_RECORD_COUNT_MISMATCH,
                f"{extra} additional decompressed byte(s) exist after the declared records",
            )
        self.payload.drain_source()


# ---------------------------------------------------------------------------
# Strict schema walker / byte-preserving projector
# ---------------------------------------------------------------------------


class _StrictWalker:
    def __init__(
        self,
        reader: _BlockByteReader,
        output: BinaryIO,
        *,
        max_collection_items: int = DEFAULT_MAX_COLLECTION_ITEMS,
    ) -> None:
        self.reader = reader
        self.output = output
        self.max_collection_items = max_collection_items
        self.zero_byte_items = 0
        self.path: list[str] = []

    def _location(self) -> str:
        return ".".join(self.path)

    def _emit(self, raw: bytes, copy: bool) -> None:
        if copy and raw:
            self.output.write(raw)

    def _transfer_bytes(self, length: int, copy: bool, *, validate_utf8: bool = False) -> None:
        if validate_utf8:
            decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")

            def write_chunk(chunk: bytes) -> None:
                try:
                    decoder.decode(chunk)
                except UnicodeDecodeError as exc:
                    raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"invalid UTF-8 string: {exc}", location=self._location()) from exc
                if copy:
                    self.output.write(chunk)

            self.reader.transfer(length, write_chunk, location=self._location())
            try:
                decoder.decode(b"", final=True)
            except UnicodeDecodeError as exc:
                raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"invalid UTF-8 string: {exc}", location=self._location()) from exc
        else:

            def write_chunk(chunk: bytes) -> None:
                if copy:
                    self.output.write(chunk)

            self.reader.transfer(length, write_chunk, location=self._location())

    def _check_collection_count(self, count: int, *, zero_byte_element: bool) -> None:
        if count < 0:
            raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"invalid normalized collection count {count}", location=self._location())
        if count > STRUCTURAL_COLLECTION_LIMIT:
            raise _BlockFailure(
                CATEGORY_COLLECTION_LIMIT,
                f"collection declares {count} elements, above the structural limit",
                location=self._location(),
            )
        if zero_byte_element:
            self.zero_byte_items += count
            if self.zero_byte_items > self.max_collection_items:
                raise _BlockFailure(
                    CATEGORY_COLLECTION_LIMIT,
                    f"more than {self.max_collection_items} zero-byte collection elements in a record",
                    location=self._location(),
                )

    def walk_record(self, schema: avro.schema.RecordSchema, selected_names: frozenset[str]) -> None:
        for field in schema.fields:
            copy_field = field.name in selected_names
            self.path.append(field.name)
            try:
                self.walk(field.type, copy=copy_field)
            finally:
                self.path.pop()

    def walk(self, schema: avro.schema.Schema, *, copy: bool) -> None:
        schema_type = schema.type

        if schema_type == "null":
            return

        if schema_type == "boolean":
            raw = self.reader.read_exact(1, location=self._location())
            if raw[0] not in (0, 1):
                raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"invalid boolean byte {raw[0]}", location=self._location())
            self._emit(raw, copy)
            return

        if schema_type in ("int", "long"):
            value, raw = self.reader.read_varint(location=self._location())
            if schema_type == "int" and not (-(1 << 31) <= value <= (1 << 31) - 1):
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    f"int value {value} is outside 32-bit range",
                    location=self._location(),
                )
            self._emit(raw, copy)
            return

        if schema_type == "float":
            self._emit(self.reader.read_exact(4, location=self._location()), copy)
            return

        if schema_type == "double":
            self._emit(self.reader.read_exact(8, location=self._location()), copy)
            return

        if schema_type == "string":
            length, raw_length = self.reader.read_varint(location=self._location())
            if length < 0:
                raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"negative string length {length}", location=self._location())
            self._emit(raw_length, copy)
            self._transfer_bytes(length, copy, validate_utf8=True)
            return

        if schema_type == "bytes":
            length, raw_length = self.reader.read_varint(location=self._location())
            if length < 0:
                raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"negative bytes length {length}", location=self._location())
            self._emit(raw_length, copy)
            self._transfer_bytes(length, copy)
            return

        if isinstance(schema, avro.schema.FixedSchema):
            size = int(schema.size)
            if size < 0:
                raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"invalid fixed size {size}", location=self._location())
            # Fixed values have no length prefix; transfer in chunks so a
            # very large fixed attachment cannot become one heap allocation.
            self._transfer_bytes(size, copy, validate_utf8=False)
            return

        if isinstance(schema, avro.schema.EnumSchema):
            index, raw_index = self.reader.read_varint(location=self._location())
            if index < 0 or index >= len(schema.symbols):
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    f"enum branch index {index} is outside {len(schema.symbols)} symbols",
                    location=self._location(),
                )
            self._emit(raw_index, copy)
            return

        if isinstance(schema, avro.schema.UnionSchema):
            index, raw_index = self.reader.read_varint(location=self._location())
            branches = schema.schemas
            if index < 0 or index >= len(branches):
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    f"union branch index {index} is outside {len(branches)} branches",
                    location=self._location(),
                )
            self._emit(raw_index, copy)
            self.walk(branches[index], copy=copy)
            return

        if isinstance(schema, avro.schema.ArraySchema):
            self._walk_array(schema.items, copy=copy)
            return

        if isinstance(schema, avro.schema.MapSchema):
            self._walk_map(schema.values, copy=copy)
            return

        if isinstance(schema, avro.schema.RecordSchema):
            for field in schema.fields:
                self.path.append(field.name)
                try:
                    self.walk(field.type, copy=copy)
                finally:
                    self.path.pop()
            return

        raise _BlockFailure(CATEGORY_FIELD_ENCODING, f"unsupported Avro schema type {schema_type!r}", location=self._location())

    def _walk_collection_blocks(
        self,
        element_schema: avro.schema.Schema,
        copy: bool,
        *,
        is_map: bool,
    ) -> None:
        zero_byte_element = self._minimum_encoded_size(element_schema) == 0
        while True:
            signed_count, raw_count = self.reader.read_varint(location=self._location())
            if signed_count == 0:
                self._emit(raw_count, copy)
                return

            sized = signed_count < 0
            count = -signed_count if sized else signed_count
            if signed_count == -(1 << 63):
                raise _BlockFailure(
                    CATEGORY_FIELD_ENCODING,
                    "collection block count is Avro LONG_MIN and cannot be negated",
                    location=self._location(),
                )
            self._check_collection_count(count, zero_byte_element=zero_byte_element)
            self._emit(raw_count, copy)

            declared_block_size: Optional[int] = None
            payload_start = 0
            if sized:
                block_size, raw_size = self.reader.read_varint(location=self._location())
                if block_size < 0:
                    raise _BlockFailure(
                        CATEGORY_FIELD_ENCODING,
                        f"negative size-declared collection block byte count {block_size}",
                        location=self._location(),
                    )
                self._emit(raw_size, copy)
                declared_block_size = block_size
                payload_start = self.reader.consumed_bytes

            for item_index in range(count):
                self.path.append(f"{'key' if is_map else 'item'}[{item_index}]")
                try:
                    if is_map:
                        key_length, raw_key_length = self.reader.read_varint(location=self._location())
                        if key_length < 0:
                            raise _BlockFailure(
                                CATEGORY_FIELD_ENCODING,
                                f"negative map key length {key_length}",
                                location=self._location(),
                            )
                        self._emit(raw_key_length, copy)
                        self._transfer_bytes(key_length, copy, validate_utf8=True)
                    self.walk(element_schema, copy=copy)
                finally:
                    self.path.pop()

            if declared_block_size is not None:
                actual_size = self.reader.consumed_bytes - payload_start
                if actual_size != declared_block_size:
                    raise _BlockFailure(
                        CATEGORY_BLOCK_SIZE_MISMATCH,
                        f"size-declared block declares {declared_block_size} payload bytes but its elements encode to {actual_size}",
                        location=self._location(),
                    )

    def _walk_array(self, item_schema: avro.schema.Schema, *, copy: bool) -> None:
        self.path.append("array")
        try:
            self._walk_collection_blocks(item_schema, copy, is_map=False)
        finally:
            self.path.pop()

    def _walk_map(self, value_schema: avro.schema.Schema, *, copy: bool) -> None:
        self.path.append("map")
        try:
            self._walk_collection_blocks(value_schema, copy, is_map=True)
        finally:
            self.path.pop()

    @staticmethod
    def _minimum_encoded_size(schema: avro.schema.Schema, visited: Optional[set[int]] = None) -> int:
        """Conservative minimum on-wire size, used only for zero-element caps."""
        if visited is None:
            visited = set()
        schema_type = schema.type
        if schema_type == "null":
            return 0
        if schema_type in ("boolean", "int", "long", "string", "bytes", "enum", "array", "map", "union"):
            # Varint branch/index/length and collection terminators make these
            # at least one byte in the cases relevant to the zero-byte cap.
            if schema_type == "union":
                branches = getattr(schema, "schemas", [])
                if not branches:
                    return 1
                return 1 + min(_StrictWalker._minimum_encoded_size(branch, visited) for branch in branches)
            return 1
        if schema_type in ("float",):
            return 4
        if schema_type == "double":
            return 8
        if isinstance(schema, avro.schema.FixedSchema):
            return max(0, int(schema.size))
        if isinstance(schema, avro.schema.RecordSchema):
            schema_id = id(schema)
            if schema_id in visited:
                return 1
            visited.add(schema_id)
            total = sum(_StrictWalker._minimum_encoded_size(field.type, visited) for field in schema.fields)
            visited.discard(schema_id)
            return total
        return 1


# ---------------------------------------------------------------------------
# Block framing and archive writing
# ---------------------------------------------------------------------------


def _open_binary_source(source: BinarySource) -> tuple[BinaryIO, bool]:
    if isinstance(source, (bytes, bytearray)):
        return io.BytesIO(bytes(source)), True
    if isinstance(source, (str, os.PathLike)):
        return open(source, "rb"), True
    if not hasattr(source, "read"):
        raise ProjectionConfigurationError("source must be a binary file-like object, bytes, or path")
    return source, False


def _open_binary_destination(destination: BinaryDestination) -> tuple[BinaryIO, bool]:
    if isinstance(destination, (str, os.PathLike)):
        return open(destination, "wb"), True
    if not hasattr(destination, "write"):
        raise ProjectionConfigurationError("destination must be a binary file-like object or path")
    return destination, False


def _terminal_dict(category: str, message: str, block_index: Optional[int] = None) -> dict[str, Any]:
    result: dict[str, Any] = {"category": category, "message": message}
    if block_index is not None:
        result["block_index"] = block_index
    return result


def _copy_spool_to_output(spool: BinaryIO, output: BinaryIO) -> int:
    spool.seek(0)
    written = 0
    while True:
        chunk = spool.read(COPY_CHUNK_SIZE)
        if not chunk:
            break
        output.write(chunk)
        written += len(chunk)
    return written


def _compress_spool_to_temp(spool: BinaryIO) -> tuple[BinaryIO, int]:
    """Compress a projected block spool as Avro raw deflate (no zlib wrapper)."""
    compressed = tempfile.TemporaryFile(mode="w+b")
    compressor = zlib.compressobj(level=zlib.Z_DEFAULT_COMPRESSION, method=zlib.DEFLATED, wbits=-15)
    spool.seek(0)
    while True:
        chunk = spool.read(COPY_CHUNK_SIZE)
        if not chunk:
            break
        compressed.write(compressor.compress(chunk))
    compressed.write(compressor.flush())
    compressed_size = compressed.tell()
    compressed.seek(0)
    return compressed, compressed_size


def _write_accepted_block(
    output: BinaryIO,
    record_count: int,
    spool: BinaryIO,
    sync_marker: bytes,
    output_codec: str,
) -> tuple[int, int]:
    """Write one completed projected block.

    Returns ``(uncompressed_payload_bytes, framed_payload_bytes)``.  For null
    codec these are equal; for deflate the second is the raw compressed length.
    """
    spool_size = spool.tell()
    framed_spool: BinaryIO = spool
    framed_size = spool_size
    compressed_spool: Optional[BinaryIO] = None
    try:
        if output_codec == "deflate":
            compressed_spool, framed_size = _compress_spool_to_temp(spool)
            framed_spool = compressed_spool

        write_long(output, record_count)
        write_long(output, framed_size)
        _copy_spool_to_output(framed_spool, output)
        output.write(sync_marker)
        output.flush()
        return spool_size, framed_size
    finally:
        if compressed_spool is not None:
            compressed_spool.close()


def project_container(
    source: BinarySource,
    destination: BinaryDestination,
    fields: Iterable[str],
    *,
    output_codec: str = "null",
    chunk_size: int = READ_CHUNK_SIZE,
    max_collection_items: Optional[int] = None,
    max_block_records: int = DEFAULT_MAX_BLOCK_RECORDS,
    raise_on_terminal: bool = False,
) -> ProjectionResult:
    """Project selected top-level fields from one Avro container.

    Parameters
    ----------
    source:
        A forward-only binary file-like object (``read(n)`` may return short
        reads) or a path.  It is never seeked.
    destination:
        A writable binary file-like object or path receiving the standard Avro
        object container.
    fields:
        Top-level record field names to retain, in any iterable order.  Output
        fields are always emitted in the source schema's order.
    output_codec:
        ``"null"`` (the default) or ``"deflate"``.  Both output block framing
        and compression are streamed through temporary spool files so a large
        retained field does not have to be resident in memory.
    chunk_size:
        Streaming I/O chunk size.
    max_collection_items:
        Defensive cumulative zero-byte element budget per top-level record.
        Defaults to :data:`DEFAULT_MAX_COLLECTION_ITEMS`.
    max_block_records:
        Defensive maximum declared records in one container block.
    raise_on_terminal:
        If true, raise :class:`_TerminalFramingFailure` after constructing the
        report for an unrecoverable framing/header error.  Default is false so
        callers receive the explicit disposition result.

    Returns
    -------
    ProjectionResult
        The projected schema and one :class:`BlockDisposition` per source block.
    """
    requested_fields = _normalize_fields(fields)
    if output_codec not in SUPPORTED_OUTPUT_CODECS:
        raise ProjectionConfigurationError(f"unsupported output codec {output_codec!r}; choose one of {SUPPORTED_OUTPUT_CODECS}")
    if max_collection_items is None:
        max_collection_items = DEFAULT_MAX_COLLECTION_ITEMS
    if max_collection_items < 0 or max_block_records <= 0:
        raise ProjectionConfigurationError("collection/block limits must be non-negative/positive")

    source_stream, owns_source = _open_binary_source(source)
    output_stream, owns_output = _open_binary_destination(destination)
    result = ProjectionResult(
        input_codec="null",
        output_codec=output_codec,
        fields=requested_fields,
        projected_schema={},
    )

    try:
        forward_source = _ForwardInput(source_stream)
        try:
            header = _read_container_header(forward_source)
        except _TerminalFramingFailure as exc:
            result.terminal_error = _terminal_dict(exc.category, exc.message)
            result.completed = False
            if raise_on_terminal:
                raise
            return result

        projected_raw, projected_text, source_schema, _selected_field_objects = _build_projected_schema(header.schema_text, requested_fields)
        result.input_codec = header.codec
        result.projected_schema = projected_raw
        result.source_sync_marker_hex = header.sync_marker.hex()

        output_sync = os.urandom(SYNC_SIZE)
        result.output_sync_marker_hex = output_sync.hex()
        try:
            _write_container_header(output_stream, projected_text, output_codec, header.metadata, output_sync)
        except OSError as exc:
            result.terminal_error = _terminal_dict(CATEGORY_OUTPUT_ERROR, f"cannot write archive header: {exc}")
            if raise_on_terminal:
                raise StrictProjectionError(result.terminal_error["message"]) from exc
            return result

        selected_names = frozenset(requested_fields)
        block_index = 0

        while True:
            # Read the next block's record count.  A zero-byte read here is the
            # normal end of the container, immediately after the prior sync.
            try:
                count_unsigned = forward_source.read_unsigned_varint()
            except _UnexpectedEnd as exc:
                if exc.got == 0 and exc.wanted == 1:
                    result.completed = True
                    break
                result.terminal_error = _terminal_dict(CATEGORY_BLOCK_TRUNCATED, "truncated block record count", block_index + 1)
                break
            except _VarintError as exc:
                result.terminal_error = _terminal_dict(CATEGORY_INVALID_BLOCK_HEADER, f"invalid block record count: {exc}", block_index + 1)
                break

            block_index += 1
            try:
                declared_records = zigzag_decode(count_unsigned)
                size_unsigned = forward_source.read_unsigned_varint()
                compressed_size = zigzag_decode(size_unsigned)
            except _UnexpectedEnd as exc:
                result.terminal_error = _terminal_dict(
                    CATEGORY_BLOCK_TRUNCATED,
                    f"truncated block header at block {block_index}: {exc}",
                    block_index,
                )
                break
            except _VarintError as exc:
                result.terminal_error = _terminal_dict(
                    CATEGORY_INVALID_BLOCK_HEADER,
                    f"invalid block byte length at block {block_index}: {exc}",
                    block_index,
                )
                break

            disposition = BlockDisposition(
                index=block_index,
                status=STATUS_REJECTED,
                declared_records=max(declared_records, 0),
                accepted_records=0,
                codec=header.codec,
                compressed_size=compressed_size if compressed_size >= 0 else 0,
            )

            header_problem: Optional[tuple[str, str]] = None
            if declared_records <= 0:
                header_problem = (
                    CATEGORY_INVALID_BLOCK_HEADER,
                    f"container block declares {declared_records} records; expected a positive count",
                )
            elif declared_records > max_block_records:
                header_problem = (
                    CATEGORY_BLOCK_RECORD_LIMIT,
                    f"block declares {declared_records} records; limit is {max_block_records}",
                )
            elif compressed_size < 0:
                header_problem = (
                    CATEGORY_INVALID_BLOCK_HEADER,
                    f"block compressed/encoded byte length is negative: {compressed_size}",
                )

            if header_problem is not None:
                category, message = header_problem
                disposition = dataclasses.replace(disposition, error_category=category, error_message=message)
                result.blocks.append(disposition)
                try:
                    if compressed_size >= 0:
                        _drain_exact_source(forward_source, compressed_size)
                    sync_marker = forward_source.read_exact(SYNC_SIZE)
                    sync_valid = sync_marker == header.sync_marker
                    disposition = dataclasses.replace(disposition, sync_valid=sync_valid)
                    result.blocks[-1] = disposition
                    if not sync_valid:
                        result.terminal_error = _terminal_dict(
                            CATEGORY_SYNC_MISMATCH,
                            "end-of-block sync marker does not match the container header",
                            block_index,
                        )
                        break
                except _UnexpectedEnd as exc:
                    disposition = dataclasses.replace(
                        disposition,
                        error_message=f"{message}; block boundary is truncated: {exc}",
                    )
                    result.blocks[-1] = disposition
                    result.terminal_error = _terminal_dict(
                        CATEGORY_BLOCK_TRUNCATED,
                        f"block {block_index} is truncated while reaching its sync marker",
                        block_index,
                    )
                    break
                continue

            spool = tempfile.TemporaryFile(mode="w+b")
            payload = _BlockPayload(forward_source, header.codec, compressed_size, chunk_size)
            reader = _BlockByteReader(payload, chunk_size)
            walker = _StrictWalker(
                reader,
                spool,
                max_collection_items=max_collection_items,
            )
            block_failure: Optional[_BlockFailure] = None
            terminal_failure: Optional[_TerminalFramingFailure] = None
            records_completed = 0

            try:
                for record_number in range(declared_records):
                    walker.zero_byte_items = 0
                    walker.walk_record(source_schema, selected_names)
                    records_completed += 1
                reader.finish()

                sync_marker = forward_source.read_exact(SYNC_SIZE)
                if sync_marker != header.sync_marker:
                    raise _TerminalFramingFailure(
                        CATEGORY_SYNC_MISMATCH,
                        "end-of-block sync marker does not match the container header",
                    )

                spool.flush()
                _uncompressed_size, framed_size = _write_accepted_block(
                    output_stream,
                    declared_records,
                    spool,
                    output_sync,
                    output_codec,
                )
                disposition = dataclasses.replace(
                    disposition,
                    status=STATUS_ACCEPTED,
                    accepted_records=declared_records,
                    output_bytes=framed_size,
                    decompressed_bytes=reader.consumed_bytes,
                    sync_valid=True,
                )
            except _BlockFailure as exc:
                failure: _BlockFailure = exc
                if exc.truncated and records_completed < declared_records:
                    # The framed payload ended before the header's record count
                    # was fully represented.  Report the count mismatch as the
                    # block-level contract failure while retaining the cause.
                    failure = _BlockFailure(
                        CATEGORY_RECORD_COUNT_MISMATCH,
                        f"block declares {declared_records} records but only {records_completed} complete record(s) were decoded: {exc.message}",
                        location=exc.location,
                    )
                block_failure = failure
                disposition = dataclasses.replace(
                    disposition,
                    error_category=failure.category,
                    error_message=failure.message,
                    location=failure.location or None,
                    decompressed_bytes=reader.consumed_bytes,
                )
            except _UnexpectedEnd as exc:
                terminal_failure = _TerminalFramingFailure(CATEGORY_BLOCK_TRUNCATED, f"block {block_index} is truncated: {exc}")
                disposition = dataclasses.replace(
                    disposition,
                    error_category=CATEGORY_BLOCK_TRUNCATED,
                    error_message=str(exc),
                    decompressed_bytes=reader.consumed_bytes,
                )
            except _TerminalFramingFailure as exc:
                terminal_failure = exc
                disposition = dataclasses.replace(
                    disposition,
                    error_category=exc.category,
                    error_message=exc.message,
                )
            except (OSError, zlib.error) as exc:
                # Defensive: streaming helpers normally normalize these, but a
                # raw I/O or zlib failure must still be a block/terminal report.
                category = CATEGORY_DECOMPRESSION if header.codec == "deflate" and isinstance(exc, zlib.error) else CATEGORY_OUTPUT_ERROR
                block_failure = _BlockFailure(category, str(exc))
                disposition = dataclasses.replace(disposition, error_category=category, error_message=str(exc))
            finally:
                spool.close()

            result.blocks.append(disposition)

            if terminal_failure is not None:
                result.terminal_error = _terminal_dict(terminal_failure.category, terminal_failure.message, block_index)
                if raise_on_terminal:
                    raise terminal_failure
                break

            if block_failure is not None:
                # The block's records must not be archived.  Advance to the
                # declared boundary and inspect the sync marker so a complete,
                # framed bad block does not prevent later blocks from reading.
                try:
                    payload.drain_source()
                    sync_marker = forward_source.read_exact(SYNC_SIZE)
                    sync_valid = sync_marker == header.sync_marker
                    result.blocks[-1] = dataclasses.replace(disposition, sync_valid=sync_valid)
                    if not sync_valid:
                        result.terminal_error = _terminal_dict(
                            CATEGORY_SYNC_MISMATCH,
                            "end-of-block sync marker does not match the container header",
                            block_index,
                        )
                        if raise_on_terminal:
                            raise _TerminalFramingFailure(CATEGORY_SYNC_MISMATCH, "sync marker mismatch")
                        break
                except _UnexpectedEnd as exc:
                    result.blocks[-1] = dataclasses.replace(
                        disposition,
                        error_message=f"{disposition.error_message}; framing recovery failed: {exc}",
                    )
                    result.terminal_error = _terminal_dict(
                        CATEGORY_BLOCK_TRUNCATED,
                        f"block {block_index} is truncated before its sync marker",
                        block_index,
                    )
                    if raise_on_terminal:
                        raise _TerminalFramingFailure(CATEGORY_BLOCK_TRUNCATED, str(exc)) from exc
                    break
                except _TerminalFramingFailure as exc:
                    result.terminal_error = _terminal_dict(exc.category, exc.message, block_index)
                    if raise_on_terminal:
                        raise
                    break
                continue

        if result.terminal_error is None:
            result.completed = True
        try:
            output_stream.flush()
        except OSError as exc:
            result.terminal_error = _terminal_dict(CATEGORY_OUTPUT_ERROR, f"cannot flush archive: {exc}")
        return result

    finally:
        if owns_source:
            source_stream.close()
        if owns_output:
            output_stream.close()


def _drain_exact_source(source: _ForwardInput, size: int) -> None:
    remaining = size
    while remaining > 0:
        chunk = source.read_some(min(READ_CHUNK_SIZE, remaining))
        if not chunk:
            raise _UnexpectedEnd(size, size - remaining)
        remaining -= len(chunk)


# Convenience aliases for callers that prefer the task's vocabulary.
strict_project = project_container
archive_projection = project_container
project_strict_container = project_container
strict_project_container = project_container


def project_container_dict(
    source: BinarySource,
    destination: BinaryDestination,
    fields: Iterable[str],
    **options: Any,
) -> dict[str, Any]:
    """Run :func:`project_container` and return its JSON-serializable report."""
    return project_container(source, destination, fields, **options).to_dict()


# A dictionary-returning spelling is useful to tests and service boundaries.
strict_projection_archive = project_container_dict
archive_strict_projection = project_container_dict


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def _parse_cli_args(argv: Optional[Sequence[str]] = None) -> Any:
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m avro.strict_projection",
        description="Strictly validate and project top-level fields of an Avro object container.",
    )
    parser.add_argument("input", nargs="?", default="-", help="input Avro container path (default: stdin)")
    parser.add_argument(
        "-o",
        "--output",
        default="-",
        help="projected Avro container path (default: stdout)",
    )
    parser.add_argument(
        "-f",
        "--fields",
        action="append",
        required=True,
        metavar="NAME[,NAME...]",
        help="top-level field(s) to retain; may be repeated",
    )
    parser.add_argument(
        "--report",
        default=None,
        help="write JSON block disposition report to this path; '-' writes stdout",
    )
    parser.add_argument(
        "--output-codec",
        choices=SUPPORTED_OUTPUT_CODECS,
        default="null",
        help="codec for the new archive (default: null)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=READ_CHUNK_SIZE,
        help="streaming chunk size in bytes (default: %(default)s)",
    )
    parser.add_argument(
        "--max-collection-items",
        type=int,
        default=DEFAULT_MAX_COLLECTION_ITEMS,
        help="defensive zero-byte collection element budget per record",
    )
    parser.add_argument(
        "--max-block-records",
        type=int,
        default=DEFAULT_MAX_BLOCK_RECORDS,
        help="maximum declared records per source block",
    )
    parser.add_argument(
        "--fail-on-block-error",
        action="store_true",
        help="exit with status 4 if at least one source block is rejected",
    )
    parser.add_argument(
        "--fail-on-terminal",
        action="store_true",
        help="exit with status 3 for an unrecoverable container framing error",
    )
    return parser.parse_args(argv)


def _collect_cli_fields(values: Sequence[str]) -> list[str]:
    fields: list[str] = []
    for value in values:
        for name in value.split(","):
            name = name.strip()
            if name and name not in fields:
                fields.append(name)
    return fields


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_cli_args(argv)
    fields = _collect_cli_fields(args.fields)

    if args.output == "-" and args.report == "-":
        import sys

        print(
            "error: --output - (archive to stdout) cannot be combined with --report - (report to stdout)",
            file=sys.stderr,
        )
        return 2

    source: BinarySource = sys_stdin_buffer() if args.input == "-" else args.input
    destination: BinaryDestination = sys_stdout_buffer() if args.output == "-" else args.output

    try:
        report = project_container(
            source,
            destination,
            fields,
            output_codec=args.output_codec,
            chunk_size=args.chunk_size,
            max_collection_items=args.max_collection_items,
            max_block_records=args.max_block_records,
        )
    except ProjectionConfigurationError as exc:
        message = json.dumps(
            {"ok": False, "terminal_error": {"category": CATEGORY_INVALID_PROJECTION, "message": str(exc)}},
            ensure_ascii=False,
        )
        import sys

        print(message, file=sys.stderr)
        return 2
    except StrictProjectionError as exc:
        import sys

        print(
            json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 1
    except OSError as exc:
        import sys

        print(
            json.dumps(
                {"ok": False, "terminal_error": {"category": CATEGORY_OUTPUT_ERROR, "message": str(exc)}},
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 1

    try:
        report_text = report.to_json() + "\n"
        if args.report:
            if args.report == "-":
                import sys

                sys.stdout.write(report_text)
            else:
                Path(args.report).write_text(report_text, encoding="utf-8")
        else:
            import sys

            stream = sys.stderr if args.output == "-" else sys.stdout
            stream.write(report_text)
    except OSError as exc:
        import sys

        print(f"error: cannot write disposition report: {exc}", file=sys.stderr)
        return 1

    if args.output == "-":
        import sys

        try:
            sys.stdout.flush()
        except BrokenPipeError:
            # The receiving process closed the pipe; the disposition report
            # has already been written to its requested destination.
            try:
                sys.stdout.close()
            except OSError:
                pass
            return 141

    if args.fail_on_terminal and report.terminal_error is not None:
        return 3
    if args.fail_on_block_error and report.rejected_block_count:
        return 4
    return 0


def sys_stdin_buffer() -> BinaryIO:
    import sys

    return sys.stdin.buffer


def sys_stdout_buffer() -> BinaryIO:
    import sys

    return sys.stdout.buffer


if __name__ == "__main__":
    raise SystemExit(main())
