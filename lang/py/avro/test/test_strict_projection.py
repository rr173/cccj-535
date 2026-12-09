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

"""Tests for the strict streaming projection archive entry point."""

from __future__ import annotations

import io
import json
import os
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib
from pathlib import Path
from typing import Any, BinaryIO, cast

import avro.datafile
import avro.io
import avro.schema
from avro import strict_projection as sp

SYNC = bytes(range(16))
SCHEMA = {
    "type": "record",
    "name": "InspectionRecord",
    "namespace": "org.example.inspection",
    "fields": [
        {"name": "record_id", "type": "long"},
        {"name": "reading", "type": "double"},
        {"name": "device_log", "type": "string"},
        {"name": "attachments", "type": {"type": "array", "items": ["null", "bytes"]}},
    ],
}
SCHEMA_TEXT = json.dumps(SCHEMA, separators=(",", ":"))


def varint(value: int) -> bytes:
    buffer = io.BytesIO()
    sp.write_long(buffer, value)
    return buffer.getvalue()


def write_varint(stream: BinaryIO, value: int) -> None:
    sp.write_long(stream, value)


def header_bytes(codec: str = "null", sync: bytes = SYNC, schema_text: str = SCHEMA_TEXT) -> bytes:
    buffer = io.BytesIO()
    metadata = {
        sp.SCHEMA_METADATA_KEY: schema_text.encode("utf-8"),
        sp.CODEC_METADATA_KEY: codec.encode("ascii"),
        "x-test": b"metadata",
    }
    sp._write_container_header(buffer, schema_text, codec, metadata, sync)
    return buffer.getvalue()


def frame_payload(payload: bytes, record_count: int, codec: str = "null", sync: bytes = SYNC) -> bytes:
    if codec == "deflate":
        compressor = zlib.compressobj(level=6, method=zlib.DEFLATED, wbits=-15)
        framed = compressor.compress(payload) + compressor.flush()
    else:
        framed = payload
    output = io.BytesIO()
    write_varint(output, record_count)
    write_varint(output, len(framed))
    output.write(framed)
    output.write(sync)
    return output.getvalue()


def plain_record(record_id: int, reading: float, log: str = "log", attachment: bytes = b"") -> bytes:
    buffer = io.BytesIO()
    write_varint(buffer, record_id)
    buffer.write(struct.pack("<d", reading))
    log_bytes = log.encode("utf-8")
    write_varint(buffer, len(log_bytes))
    buffer.write(log_bytes)
    if attachment:
        write_varint(buffer, 1)  # one array item
        write_varint(buffer, 1)  # union branch "bytes"
        write_varint(buffer, len(attachment))
        buffer.write(attachment)
    write_varint(buffer, 0)  # end attachments array
    return buffer.getvalue()


def good_sized_union_record(record_id: int = 4, reading: float = 4.25) -> bytes:
    # One size-declared block containing two union items: null and bytes("abc").
    item_payload = b"\x00" + varint(1) + varint(3) + b"abc"
    buffer = io.BytesIO()
    write_varint(buffer, record_id)
    buffer.write(struct.pack("<d", reading))
    log = b"good-sized"
    write_varint(buffer, len(log))
    buffer.write(log)
    write_varint(buffer, -2)
    write_varint(buffer, len(item_payload))
    buffer.write(item_payload)
    write_varint(buffer, 0)
    return buffer.getvalue()


def bad_sized_union_record(record_id: int = 2, reading: float = 2.5) -> bytes:
    buffer = io.BytesIO()
    write_varint(buffer, record_id)
    buffer.write(struct.pack("<d", reading))
    log = b"bad"
    write_varint(buffer, len(log))
    buffer.write(log)
    # Size-declared array block: count=-1, payload byte size=1.  The single
    # union branch index 9 is outside ["null", "bytes"].
    write_varint(buffer, -1)
    write_varint(buffer, 1)
    write_varint(buffer, 9)
    write_varint(buffer, 0)
    return buffer.getvalue()


def trailing_good_record(record_id: int = 5, reading: float = 5.5) -> bytes:
    return plain_record(record_id, reading, "after", b"y")


def build_mixed_container(codec: str = "null", *, bad_block: bool = True) -> bytes:
    data = header_bytes(codec=codec)
    data += frame_payload(
        plain_record(1, 1.25, "first", b"x") + good_sized_union_record(),
        2,
        codec,
    )
    if bad_block:
        data += frame_payload(bad_sized_union_record(), 1, codec)
    data += frame_payload(trailing_good_record(), 1, codec)
    return data


class ShortReadReader(io.BytesIO):
    """A forward-only reader that deliberately returns at most ``chunk`` bytes."""

    def __init__(self, data: bytes, chunk: int = 1) -> None:
        super().__init__(data)
        self._chunk = chunk

    def read(self, size: int | None = -1) -> bytes:
        if size is None or size < 0:
            size = self._chunk
        else:
            size = min(size, self._chunk)
        return super().read(size)


def read_avro_rows(path: Path) -> tuple[list[dict[str, Any]], str, list[str]]:
    with path.open("rb") as stream:
        reader = avro.datafile.DataFileReader(stream, avro.io.DatumReader())
        schema = json.loads(reader.schema)
        rows = cast(list[dict[str, Any]], list(reader))
        return rows, reader.codec, [field["name"] for field in schema["fields"]]


class StrictProjectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.temp_dir = Path(self._temp.name)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def test_mixed_blocks_are_dispositioned_and_projected_in_order(self) -> None:
        source = self.temp_dir / "mixed.avro"
        output = self.temp_dir / "projected.avro"
        source.write_bytes(build_mixed_container("null"))

        report = sp.project_container(source, output, ["record_id", "reading"])

        self.assertTrue(report.completed)
        self.assertIsNone(report.terminal_error)
        self.assertEqual(3, len(report.blocks))
        self.assertEqual(2, report.accepted_block_count)
        self.assertEqual(1, report.rejected_block_count)
        self.assertEqual(3, report.accepted_record_count)

        first, bad, third = report.blocks
        self.assertEqual(1, first.index)
        self.assertEqual(sp.STATUS_ACCEPTED, first.status)
        self.assertEqual(2, first.accepted_records)
        self.assertTrue(first.sync_valid)

        self.assertEqual(2, bad.index)
        self.assertEqual(sp.STATUS_REJECTED, bad.status)
        self.assertEqual(0, bad.accepted_records)
        self.assertEqual(sp.CATEGORY_FIELD_ENCODING, bad.error_category)
        self.assertIn("union branch index 9", bad.error_message or "")
        self.assertEqual("attachments.array.item[0]", bad.location)
        self.assertTrue(bad.sync_valid)

        self.assertEqual(3, third.index)
        self.assertEqual(sp.STATUS_ACCEPTED, third.status)
        self.assertEqual(1, third.accepted_records)

        rows, codec, field_names = read_avro_rows(output)
        self.assertEqual("null", codec)
        self.assertEqual(["record_id", "reading"], field_names)
        self.assertEqual(
            [
                {"record_id": 1, "reading": 1.25},
                {"record_id": 4, "reading": 4.25},
                {"record_id": 5, "reading": 5.5},
            ],
            rows,
        )

    def test_requested_order_does_not_change_source_field_order(self) -> None:
        source = self.temp_dir / "order.avro"
        output = self.temp_dir / "order-out.avro"
        source.write_bytes(build_mixed_container())

        report = sp.project_container(source, output, ["reading", "record_id"])

        self.assertEqual(("reading", "record_id"), report.fields)
        self.assertEqual(
            ["record_id", "reading"],
            [field["name"] for field in report.projected_schema["fields"]],
        )
        _, _, field_names = read_avro_rows(output)
        self.assertEqual(["record_id", "reading"], field_names)

    def test_deflate_input_and_deflate_output(self) -> None:
        source = self.temp_dir / "deflate.avro"
        output = self.temp_dir / "deflate-out.avro"
        source.write_bytes(build_mixed_container("deflate"))

        report = sp.project_container(source, output, ["record_id", "reading"], output_codec="deflate")

        self.assertTrue(report.completed)
        self.assertIsNone(report.terminal_error)
        self.assertEqual("deflate", report.input_codec)
        self.assertEqual("deflate", report.output_codec)
        self.assertEqual(sp.CATEGORY_FIELD_ENCODING, report.blocks[1].error_category)
        rows, codec, _ = read_avro_rows(output)
        self.assertEqual("deflate", codec)
        self.assertEqual(
            [
                {"record_id": 1, "reading": 1.25},
                {"record_id": 4, "reading": 4.25},
                {"record_id": 5, "reading": 5.5},
            ],
            rows,
        )

    def test_short_read_forward_only_reader(self) -> None:
        data = build_mixed_container("deflate")
        output = io.BytesIO()
        report = sp.project_container(ShortReadReader(data, 1), output, ["record_id", "reading"])

        self.assertTrue(report.completed, report.terminal_error)
        self.assertEqual(3, report.accepted_record_count)
        self.assertEqual(sp.CATEGORY_FIELD_ENCODING, report.blocks[1].error_category)
        output.seek(0)
        reader = avro.datafile.DataFileReader(output, avro.io.DatumReader())
        rows = list(reader)
        self.assertEqual(3, len(rows))

    def test_complex_nested_types_are_copied_and_validated(self) -> None:
        schema = {
            "type": "record",
            "name": "ComplexRecord",
            "fields": [
                {"name": "id", "type": "long"},
                {
                    "name": "profile",
                    "type": {
                        "type": "record",
                        "name": "Profile",
                        "fields": [
                            {"name": "name", "type": "string"},
                            {"name": "score", "type": "double"},
                            {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["A", "B"]}},
                            {"name": "hash", "type": {"type": "fixed", "name": "Hash", "size": 4}},
                            {"name": "tags", "type": {"type": "array", "items": "string"}},
                            {"name": "attrs", "type": {"type": "map", "values": "long"}},
                            {"name": "maybe", "type": ["null", "string"]},
                        ],
                    },
                },
                {"name": "dropped", "type": "bytes"},
            ],
        }
        schema_object = avro.schema.parse(json.dumps(schema))
        source = self.temp_dir / "complex.avro"
        output = self.temp_dir / "complex-out.avro"
        datum = {
            "id": 7,
            "profile": {
                "name": "node-1",
                "score": 1.5,
                "kind": "A",
                "hash": b"\x01\x02\x03\x04",
                "tags": ["alpha", "beta"],
                "attrs": {"x": 1, "y": 2},
                "maybe": "present",
            },
            "dropped": b"large discarded value",
        }
        with source.open("wb") as stream:
            writer = avro.datafile.DataFileWriter(stream, avro.io.DatumWriter(), schema_object, "deflate")
            writer.append(datum)
            writer.close()

        report = sp.project_container(source, output, ["id", "profile"])
        self.assertIsNone(report.terminal_error, report.terminal_error)
        self.assertEqual(sp.STATUS_ACCEPTED, report.blocks[0].status)

        rows, _, field_names = read_avro_rows(output)
        self.assertEqual(["id", "profile"], field_names)
        self.assertEqual([{"id": 7, "profile": datum["profile"]}], rows)

    def test_size_declared_block_size_mismatch_is_block_error(self) -> None:
        # Use a schema whose first field is the record id and second is the
        # size-declared array under test.  The header says one payload byte,
        # but the encoded union item is longer.  The sync marker stays intact.
        size_schema = {
            "type": "record",
            "name": "SizeOnly",
            "fields": [
                {"name": "id", "type": "long"},
                {"name": "items", "type": {"type": "array", "items": ["null", "bytes"]}},
            ],
        }
        size_schema_text = json.dumps(size_schema, separators=(",", ":"))
        payload = io.BytesIO()
        write_varint(payload, 1)  # record id
        write_varint(payload, -1)  # sized array block
        write_varint(payload, 99)  # deliberately wrong byte count
        write_varint(payload, 0)  # union null branch
        write_varint(payload, 0)  # array terminator
        data = header_bytes(schema_text=size_schema_text) + frame_payload(payload.getvalue(), 1)
        output = self.temp_dir / "size-mismatch.avro"
        report = sp.project_container(io.BytesIO(data), output, ["id"])
        self.assertEqual(1, len(report.blocks))
        self.assertEqual(sp.CATEGORY_BLOCK_SIZE_MISMATCH, report.blocks[0].error_category)
        self.assertTrue(report.blocks[0].sync_valid)
        rows, _, field_names = read_avro_rows(output)
        self.assertEqual([], rows)
        self.assertEqual(["id"], field_names)

    def test_fewer_records_than_declared_is_count_mismatch(self) -> None:
        count_schema = {
            "type": "record",
            "name": "CountOnly",
            "fields": [{"name": "id", "type": "long"}],
        }
        count_schema_text = json.dumps(count_schema, separators=(",", ":"))
        payload = varint(1)  # Exactly one encoded record.
        data = header_bytes(schema_text=count_schema_text) + frame_payload(payload, 2)
        output = self.temp_dir / "count-short.avro"
        report = sp.project_container(io.BytesIO(data), output, ["id"])
        self.assertEqual(sp.CATEGORY_RECORD_COUNT_MISMATCH, report.blocks[0].error_category)
        self.assertIn("only 1 complete record", report.blocks[0].error_message or "")
        self.assertTrue(report.blocks[0].sync_valid)
        rows, _, field_names = read_avro_rows(output)
        self.assertEqual([], rows)
        self.assertEqual(["id"], field_names)

    def test_corrupt_deflate_stream_is_block_error_and_later_block_runs(self) -> None:
        bad_payload = bad_sized_union_record()
        compressor = zlib.compressobj(level=6, method=zlib.DEFLATED, wbits=-15)
        compressed = compressor.compress(bad_payload) + compressor.flush()
        corrupt = bytes([compressed[0] ^ 0xFF]) + compressed[1:]

        data = header_bytes("deflate")
        data += frame_payload(plain_record(1, 1.0), 1, "deflate")
        corrupt_block = io.BytesIO()
        write_varint(corrupt_block, 1)
        write_varint(corrupt_block, len(corrupt))
        corrupt_block.write(corrupt)
        corrupt_block.write(SYNC)
        data += corrupt_block.getvalue()
        data += frame_payload(trailing_good_record(3, 3.0), 1, "deflate")

        output = self.temp_dir / "corrupt-deflate-out.avro"
        report = sp.project_container(io.BytesIO(data), output, ["record_id", "reading"])

        self.assertIsNone(report.terminal_error)
        self.assertEqual(2, report.accepted_block_count)
        self.assertEqual(1, report.rejected_block_count)
        self.assertEqual(sp.CATEGORY_DECOMPRESSION, report.blocks[1].error_category)
        self.assertTrue(report.blocks[1].sync_valid)
        rows, _, _ = read_avro_rows(output)
        self.assertEqual([{"record_id": 1, "reading": 1.0}, {"record_id": 3, "reading": 3.0}], rows)

    def test_truncated_block_is_terminal_but_previous_block_is_archiveable(self) -> None:
        good = frame_payload(plain_record(1, 1.0), 1)
        truncated_header = varint(1) + varint(100) + b"abc"
        data = header_bytes() + good + truncated_header
        output = self.temp_dir / "truncated-out.avro"
        report = sp.project_container(io.BytesIO(data), output, ["record_id", "reading"])

        self.assertFalse(report.completed)
        terminal_error = report.terminal_error
        self.assertIsNotNone(terminal_error)
        assert terminal_error is not None
        self.assertEqual(sp.CATEGORY_BLOCK_TRUNCATED, terminal_error["category"])
        self.assertEqual(2, terminal_error["block_index"])
        rows, _, _ = read_avro_rows(output)
        self.assertEqual([{"record_id": 1, "reading": 1.0}], rows)

    def test_sync_mismatch_is_terminal(self) -> None:
        data = header_bytes(sync=SYNC)
        data += frame_payload(plain_record(1, 1.0), 1, sync=SYNC)
        data += frame_payload(plain_record(2, 2.0), 1, sync=b"!" * 16)
        output = self.temp_dir / "sync-out.avro"
        report = sp.project_container(io.BytesIO(data), output, ["record_id", "reading"])

        terminal_error = report.terminal_error
        self.assertIsNotNone(terminal_error)
        assert terminal_error is not None
        self.assertEqual(sp.CATEGORY_SYNC_MISMATCH, terminal_error["category"])
        self.assertEqual(2, terminal_error["block_index"])
        rows, _, _ = read_avro_rows(output)
        self.assertEqual([{"record_id": 1, "reading": 1.0}], rows)

    def test_invalid_header_is_terminal_report(self) -> None:
        output = self.temp_dir / "bad-header.avro"
        report = sp.project_container(io.BytesIO(b"not an avro container"), output, ["record_id"])
        self.assertFalse(report.completed)
        terminal_error = report.terminal_error
        self.assertIsNotNone(terminal_error)
        assert terminal_error is not None
        self.assertEqual(sp.CATEGORY_INVALID_CONTAINER_HEADER, terminal_error["category"])
        self.assertEqual([], report.blocks)
        self.assertEqual(0, output.stat().st_size)

    def test_same_process_can_process_another_container_after_bad_input(self) -> None:
        bad_source = self.temp_dir / "bad.avro"
        good_source = self.temp_dir / "good.avro"
        bad_output = self.temp_dir / "bad-out.avro"
        good_output = self.temp_dir / "good-out.avro"
        bad_source.write_bytes(build_mixed_container())
        good_source.write_bytes(build_mixed_container(bad_block=False))

        first = sp.project_container(bad_source, bad_output, ["record_id"])
        second = sp.project_container(good_source, good_output, ["record_id"])

        self.assertEqual(1, first.rejected_block_count)
        self.assertTrue(second.completed)
        self.assertEqual(2, second.accepted_block_count)
        self.assertEqual(3, second.accepted_record_count)
        rows, _, _ = read_avro_rows(good_output)
        self.assertEqual([1, 4, 5], [row["record_id"] for row in rows])

    def test_invalid_field_name_raises_configuration_error(self) -> None:
        source = self.temp_dir / "x.avro"
        output = self.temp_dir / "x-out.avro"
        source.write_bytes(header_bytes())
        with self.assertRaises(sp.ProjectionConfigurationError):
            sp.project_container(source, output, ["does_not_exist"])

    def test_large_discarded_value_is_streamed(self) -> None:
        size = 2 * 1024 * 1024
        payload = io.BytesIO()
        write_varint(payload, 1)
        payload.write(struct.pack("<d", 9.0))
        log = b"x"
        write_varint(payload, len(log))
        payload.write(log)
        write_varint(payload, 0)  # attachments array
        # Add a discarded top-level bytes-like string field by using a second
        # record? The fixed SCHEMA has device_log string; encode a long string.
        # Rebuild record with a 2 MiB device_log instead.
        payload = io.BytesIO()
        write_varint(payload, 1)
        payload.write(struct.pack("<d", 9.0))
        big_log = b"z" * size
        write_varint(payload, len(big_log))
        payload.write(big_log)
        write_varint(payload, 0)
        data = header_bytes() + frame_payload(payload.getvalue(), 1)
        output = self.temp_dir / "large-discarded.avro"
        report = sp.project_container(io.BytesIO(data), output, ["record_id", "reading"], chunk_size=4096)
        self.assertTrue(report.completed, report.terminal_error)
        self.assertEqual(1, report.accepted_block_count)
        self.assertGreaterEqual(report.blocks[0].decompressed_bytes or 0, size)
        rows, _, _ = read_avro_rows(output)
        self.assertEqual([{"record_id": 1, "reading": 9.0}], rows)

    def test_cli_entry_point_writes_archive_and_report(self) -> None:
        source = self.temp_dir / "cli.avro"
        output = self.temp_dir / "cli-out.avro"
        report_path = self.temp_dir / "report.json"
        source.write_bytes(build_mixed_container("deflate"))
        env = dict(os.environ)
        env["PYTHONPATH"] = str(Path(avro.__file__).resolve().parents[1])
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "avro.strict_projection",
                str(source),
                "--output",
                str(output),
                "--fields",
                "record_id,reading",
                "--report",
                str(report_path),
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        self.assertEqual(0, completed.returncode, completed.stderr)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(3, report["summary"]["blocks_total"])
        self.assertEqual(1, report["summary"]["blocks_rejected"])
        self.assertEqual(sp.CATEGORY_FIELD_ENCODING, report["blocks"][1]["error_category"])
        rows, codec, _ = read_avro_rows(output)
        self.assertEqual("null", codec)
        self.assertEqual(3, len(rows))


if __name__ == "__main__":
    unittest.main(verbosity=2)
