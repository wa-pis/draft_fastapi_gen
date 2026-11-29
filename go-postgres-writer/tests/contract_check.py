"""Check the shared stream-writer HTTP contract against a dedicated test service.

Required: WRITER_TEST_API_URL and WRITER_API_TOKEN. An optional
WRITER_TEST_DATABASE_URL enables committed-row/rollback checks and cleanup of only
this process's generated upload IDs. Install tests/requirements.txt first.
Run without -O so assertions remain enabled. Every JSON response is checked against
the bundled openapi.json; NDJSON bodies remain streaming and are checked separately.
"""

import argparse
import asyncio
import hashlib
import json
import os
import re
import socket
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
from jsonschema import Draft202012Validator, FormatChecker


def decoded(data):
    return json.loads(data, parse_int=Decimal, parse_float=Decimal)


def expect(response, status, label):
    assert response.status_code == status, (
        label,
        response.status_code,
        response.text[:400],
    )
    return response


class ResponseSchemas:
    def __init__(self, document, base_url):
        self.document = document
        self.base_path = urlsplit(base_url).path.rstrip("/")
        self.checked_json_responses = 0
        self.operations = []
        self.format_checker = FormatChecker()
        assert {"uuid", "date-time"} <= self.format_checker.checkers.keys(), (
            "Install tests/requirements.txt: UUID and date-time format checks are required"
        )
        for path, path_item in document["paths"].items():
            pattern = re.compile("^" + re.escape(path).replace(r"\{upload_id\}", "[^/]+") + "$")
            for method, operation in path_item.items():
                if method not in {"get", "put"}:
                    continue
                responses = {}
                for status, response in operation["responses"].items():
                    response = self.resolve(response)
                    schemas = {}
                    for media_type, content in response.get("content", {}).items():
                        if "schema" in content:
                            schemas[media_type] = self.validator(content["schema"])
                    responses[status] = (response, schemas)
                self.operations.append((pattern, method.upper(), responses))

    def resolve(self, value):
        while "$ref" in value:
            reference = value["$ref"]
            assert reference.startswith("#/"), reference
            value = self.document
            for part in reference[2:].split("/"):
                value = value[part.replace("~1", "/").replace("~0", "~")]
        return value

    def validator(self, schema):
        rooted = schema | {"components": self.document["components"]}
        Draft202012Validator.check_schema(rooted)
        return Draft202012Validator(rooted, format_checker=self.format_checker)

    @staticmethod
    def validate(validator, value, label):
        errors = list(validator.iter_errors(value))
        assert not errors, (
            label,
            [
                {"path": list(error.absolute_path), "message": error.message[:600]}
                for error in errors[:5]
            ],
        )

    async def __call__(self, response):
        path = response.request.url.path.removeprefix(self.base_path)
        if path == "/openapi.json":
            return
        method = response.request.method
        matches = [
            responses
            for pattern, operation_method, responses in self.operations
            if operation_method == method and pattern.fullmatch(path)
        ]
        assert len(matches) == 1, ("Undocumented operation", method, path)
        status = str(response.status_code)
        assert status in matches[0], ("Undocumented response status", method, path, status)
        definition, validators = matches[0][status]
        label = f"{method} {path} {status}"
        for name, header in definition.get("headers", {}).items():
            header = self.resolve(header)
            value = response.headers.get(name)
            assert value is not None or not header.get("required"), (label, "missing header", name)
            if value is not None and "schema" in header:
                header_schema = header["schema"]
                if self.resolve(header_schema).get("type") == "integer":
                    assert re.fullmatch(r"[0-9]+", value), (label, name, value)
                    value = int(value)
                self.validate(self.validator(header_schema), value, (label, name))
        media_type = response.headers.get("content-type", "").split(";", 1)[0].lower()
        assert media_type in definition.get("content", {}), (label, "Content-Type", media_type)
        if media_type == "application/x-ndjson":
            return
        assert media_type == "application/json", (label, "unexpected media type", media_type)
        await response.aread()
        assert media_type in validators, (label, "missing JSON response schema")
        self.validate(
            validators[media_type], json.loads(response.content, parse_float=Decimal), label
        )
        self.checked_json_responses += 1


class ContractCheck:
    def __init__(self, client, base_url, token, schemas, database=None):
        self.client = client
        self.base_url = base_url
        self.token = token
        self.database = database
        self.schemas = schemas
        self.ids = []
        self.cases = []
        self.observations = {}
        self.auth = {"Authorization": f"Bearer {token}"}
        self.ndjson = self.auth | {"Content-Type": "application/x-ndjson"}

    def new_id(self):
        upload_id = uuid4()
        self.ids.append(upload_id)
        return upload_id

    def path(self, upload_id):
        return f"/v1/uploads/{upload_id}"

    async def put(self, upload_id, body, status=201, headers=None):
        response = await self.client.put(
            self.path(upload_id), content=body, headers=self.ndjson if headers is None else headers
        )
        return expect(response, status, f"PUT {upload_id}")

    async def assert_absent(self, upload_id):
        expect(
            await self.client.get(self.path(upload_id), headers=self.auth), 404, "absent receipt"
        )
        if self.database is not None:
            counts = await self.database.fetchrow(
                "SELECT (SELECT count(*) FROM stream_writer.uploads WHERE upload_id=$1) AS receipts, "
                "(SELECT count(*) FROM stream_writer.rows WHERE upload_id=$1) AS rows",
                upload_id,
            )
            assert counts["receipts"] == counts["rows"] == 0, dict(counts)

    async def health_and_openapi(self):
        assert expect(await self.client.get("/health/live"), 200, "liveness").json() == {
            "status": "ok"
        }
        expect(await self.client.get("/health/ready"), 401, "readiness auth")
        expect(await self.client.get("/health/ready", headers=self.auth), 200, "readiness")
        expect(
            await self.client.get("/health/ready", headers={"Authorization": "Bearer invalid"}),
            401,
            "invalid bearer",
        )
        response = await self.client.get("/health/ready", headers=self.auth)
        assert response.json() == {"status": "ok"}
        schema = expect(await self.client.get("/openapi.json"), 200, "OpenAPI").json()
        assert schema == self.schemas.document, "Served OpenAPI differs from the bundled contract"
        assert schema["openapi"] == "3.1.0" and schema["info"]["version"] == "1.0.0"
        assert set(schema["paths"]) == {
            "/health/live",
            "/health/ready",
            "/v1/uploads/{upload_id}",
            "/v1/uploads/{upload_id}/rows",
            "/v1/uploads/{upload_id}/rows/stream",
        }
        expect(
            await self.client.get("/v1/uploads/not-a-uuid", headers=self.auth),
            422,
            "UUID validation",
        )
        upload_id = self.new_id()
        for suffix in ("", "/rows", "/rows/stream"):
            expect(await self.client.get(self.path(upload_id) + suffix), 401, "read auth")
            expect(
                await self.client.get(self.path(upload_id) + suffix, headers=self.auth),
                404,
                "missing result",
            )
        await self.put(upload_id, b"{}\n", 401, {"Content-Type": "application/x-ndjson"})
        self.cases.append("health_auth_openapi_missing_upload_uuid")

    async def uuid_representations(self):
        upload_id = self.new_id()
        canonical = str(upload_id)
        body = b'{"uuid":true}\n'
        await self.put(upload_id, body)
        accepted = (
            canonical,
            canonical.upper(),
            upload_id.hex,
            upload_id.hex.upper(),
            "{" + canonical + "}",
            "{" + canonical.upper() + "}",
            "urn:uuid:" + canonical,
            "urn:uuid:" + canonical.upper(),
        )
        routes = (("PUT", ""), ("GET", ""), ("GET", "/rows"), ("GET", "/rows/stream"))
        for representation in accepted:
            for method, suffix in routes:
                response = await self.client.request(
                    method,
                    self.path(representation) + suffix,
                    headers=self.ndjson if method == "PUT" else self.auth,
                    content=body if method == "PUT" else None,
                )
                expect(response, 200, f"UUID representation {representation} {method} {suffix}")
                if suffix == "/rows/stream":
                    assert [decoded(line) for line in response.content.splitlines()] == [
                        {"row_number": 1, "data": {"uuid": True}}
                    ]
                else:
                    assert response.json()["upload_id"] == canonical
                if method == "PUT":
                    assert response.json()["reused"] is True

        rejected = (
            "not-a-uuid",
            canonical.replace("-", "x"),
            canonical.replace("-", "_"),
            canonical[:-1] + "g",
            canonical[:8] + canonical[9:14] + "-" + canonical[14:],
            "{" + upload_id.hex + "}",
            "urn:uuid:" + upload_id.hex,
            "urn:uuid:{" + canonical + "}",
            "URN:UUID:" + canonical,
            " " + canonical,
            canonical + " ",
            canonical + "🌊",
        )
        for representation in rejected:
            for method, suffix in routes:
                response = await self.client.request(
                    method,
                    self.path(representation) + suffix,
                    headers=self.ndjson if method == "PUT" else self.auth,
                    content=body if method == "PUT" else None,
                )
                expect(response, 422, f"invalid UUID {representation} {method} {suffix}")
                detail = response.json()["detail"]
                assert isinstance(detail, list) and detail, response.text
                assert detail[0]["loc"] == ["path", "upload_id"], response.text
                assert all(key in detail[0] for key in ("loc", "msg", "type")), response.text
        self.observations["uuid_accepted_representations"] = len(accepted)
        self.observations["uuid_rejected_representations"] = len(rejected)
        self.cases.append("uuid_shapes_normalize_and_reject_corrupt_separators_on_all_routes")

    async def headers(self):
        for extra in (
            {"Content-Type": "application/json"},
            {"Content-Type": "application/x-ndjson; charset=latin-1"},
            {"Content-Encoding": "gzip"},
        ):
            upload_id = self.new_id()
            await self.put(upload_id, b"{}\n", 415, self.ndjson | extra)
            await self.assert_absent(upload_id)
        self.cases.append("content_type_charset_encoding")

    async def readback_and_replay(self):
        upload_id = self.new_id()
        path = self.path(upload_id)
        body = (
            b'{"number":9007199254740993,"decimal":123.4567890123456789012345,"exponent":1e400}\r\n'
            + '{"text":"Привет 🌊","nested":{"array":[null,false,{"x":"a\\n\\t"}]}}\r\n'.encode()
            + b'{"payload":"'
            + b"x" * (300 * 1024)
            + b'"}\n'
            + b'{"escaped_pair":"\\ud83d\\ude00","escaped_control":"\\u0001"}'
        )
        expected_data = [decoded(line) for line in body.splitlines()]
        expected_rows = [
            {"row_number": index, "data": item} for index, item in enumerate(expected_data, 1)
        ]

        async def chunks():
            sizes = (1, 3, 17, 65537)
            start, index = 0, 0
            while start < len(body):
                stop = min(len(body), start + sizes[index % len(sizes)])
                yield body[start:stop]
                start, index = stop, index + 1

        response = await self.put(upload_id, chunks())
        receipt = response.json()
        assert set(receipt) == {
            "upload_id",
            "sha256",
            "row_count",
            "byte_count",
            "committed_at",
            "reused",
        }
        assert receipt["upload_id"] == str(upload_id) and receipt["row_count"] == len(expected_rows)
        assert (
            receipt["byte_count"] == len(body)
            and receipt["sha256"] == hashlib.sha256(body).hexdigest()
        )
        assert receipt["reused"] is False
        assert datetime.fromisoformat(receipt["committed_at"]).tzinfo is not None
        lookup = expect(await self.client.get(path, headers=self.auth), 200, "receipt lookup")
        assert lookup.json() == receipt
        replay = await self.put(upload_id, body, 200)
        assert replay.json() == receipt | {"reused": True}
        conflict = await self.put(upload_id, b'{"different":1}\n', 409)
        assert conflict.json()["error"] == "upload_conflict"
        assert conflict.json()["upload_id"] == str(upload_id)

        response = expect(
            await self.client.get(
                path + "/rows", headers=self.auth, params={"limit": 2, "offset": 0}
            ),
            200,
            "offset first page",
        )
        assert response.headers["cache-control"] == "no-store"
        assert decoded(response.content) == {
            "upload_id": str(upload_id),
            "row_count": len(expected_rows),
            "limit": 2,
            "offset": 0,
            "rows": expected_rows[:2],
        }
        for after, rows, next_after in (
            (0, expected_rows[:2], 2),
            (2, expected_rows[2:], None),
            (99, [], None),
        ):
            page = expect(
                await self.client.get(
                    path + "/rows",
                    headers=self.auth,
                    params={"limit": 2, "after_row_number": after},
                ),
                200,
                "keyset page",
            )
            assert decoded(page.content) == {
                "upload_id": str(upload_id),
                "row_count": len(expected_rows),
                "limit": 2,
                "after_row_number": after,
                "next_after_row_number": next_after,
                "rows": rows,
            }
        end = expect(
            await self.client.get(path + "/rows", headers=self.auth, params={"offset": 99}),
            200,
            "past end",
        )
        assert end.json()["rows"] == [] and end.json()["row_count"] == len(expected_rows)
        for params in (
            {"limit": 0},
            {"limit": 1001},
            {"offset": -1},
            {"after_row_number": -1},
            {"offset": 0, "after_row_number": 0},
            {"after_row_number": 2**63},
            {"limit": "no"},
        ):
            expect(
                await self.client.get(path + "/rows", headers=self.auth, params=params),
                422,
                "page validation",
            )
        async with self.client.stream("GET", path + "/rows/stream", headers=self.auth) as stream:
            assert stream.status_code == 200 and stream.headers["x-row-count"] == str(
                len(expected_rows)
            )
            assert stream.headers["cache-control"] == "no-store"
            assert stream.headers["content-type"].split(";")[0] == "application/x-ndjson"
            parts = [chunk async for chunk in stream.aiter_raw()]
        output = b"".join(parts)
        assert output.endswith(b"\n")
        assert [decoded(line) for line in output.splitlines()] == expected_rows
        self.observations["ndjson_received_chunk_bytes_max"] = max(map(len, parts))
        if self.database is not None:
            records = await self.database.fetch(
                "SELECT row_number, data::text, ndjson_bytes FROM stream_writer.rows "
                "WHERE upload_id=$1 ORDER BY row_number",
                upload_id,
            )
            assert len(records) == len(expected_data)
            for row, item, line in zip(
                records, expected_data, output.splitlines(keepends=True), strict=True
            ):
                assert decoded(row["data"]) == item
                if row["ndjson_bytes"] is not None:
                    assert row["ndjson_bytes"] == len(line)
        self.cases.append("streamed_upload_receipt_replay_conflict_precise_pages_ndjson")

    async def large_page_and_wire_stream(self):
        upload_id = self.new_id()
        path = self.path(upload_id)
        payload = "🌊" * (175 * 1024)
        line = (
            b'{"payload":"'
            + payload.encode()
            + b'","integer":9007199254740993,"decimal":123.4567890123456789012345,"exponent":1e400}\n'
        )
        count = 24
        expected = {
            "payload": payload,
            "integer": Decimal(9007199254740993),
            "decimal": Decimal("123.4567890123456789012345"),
            "exponent": Decimal("1e400"),
        }

        async def body():
            for _ in range(count):
                yield line

        receipt = (await self.put(upload_id, body())).json()
        digest = hashlib.sha256()
        for _ in range(count):
            digest.update(line)
        assert receipt["row_count"] == count
        assert receipt["byte_count"] == len(line) * count
        assert receipt["sha256"] == digest.hexdigest()
        rejected = expect(
            await self.client.get(path + "/rows", headers=self.auth, params={"limit": count}),
            413,
            "16 MiB page cap",
        )
        assert rejected.json()["error"] == "page_too_large"
        one = expect(
            await self.client.get(path + "/rows", headers=self.auth, params={"limit": 1}),
            200,
            "smaller page remains readable",
        )
        assert decoded(one.content)["rows"] == [{"row_number": 1, "data": expected}]

        parsed = urlsplit(self.base_url)
        pending = bytearray()
        rows, total, chunk_count, largest = 0, 0, 0, 0

        def consume(chunk):
            nonlocal rows, total, chunk_count, largest
            total += len(chunk)
            chunk_count += 1
            largest = max(largest, len(chunk))
            pending.extend(chunk)
            while (end := pending.find(b"\n")) >= 0:
                record = decoded(pending[:end])
                rows += 1
                assert record == {"row_number": rows, "data": expected}
                del pending[: end + 1]

        # Parse HTTP/1.1 framing directly: httpx/TCP receive chunks can hide a
        # server-side chunk larger than 128 KiB by splitting it during reads.
        if parsed.scheme == "http":
            reader, writer = await asyncio.open_connection(parsed.hostname, parsed.port or 80)
            target = parsed.path.rstrip("/") + path + "/rows/stream"
            writer.write(
                (
                    f"GET {target} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                    f"Authorization: Bearer {self.token}\r\nConnection: close\r\n\r\n"
                ).encode("ascii")
            )
            await writer.drain()
            try:
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 30)
                lines = head.decode("iso-8859-1").split("\r\n")
                assert lines[0].split()[1] == "200", lines[0]
                headers = dict(line.split(":", 1) for line in lines[1:] if ":" in line)
                headers = {key.lower(): value.strip() for key, value in headers.items()}
                assert headers["transfer-encoding"].lower() == "chunked"
                assert headers["x-row-count"] == str(count)
                assert headers["cache-control"] == "no-store"
                while True:
                    encoded_size = await asyncio.wait_for(reader.readuntil(b"\r\n"), 30)
                    size = int(encoded_size.split(b";", 1)[0].strip(), 16)
                    if size == 0:
                        assert await reader.readuntil(b"\r\n") == b"\r\n"
                        break
                    assert 0 < size <= 128 * 1024, ("NDJSON HTTP chunk exceeds 128 KiB", size)
                    consume(await asyncio.wait_for(reader.readexactly(size), 30))
                    assert await reader.readexactly(2) == b"\r\n"
            finally:
                writer.close()
                await writer.wait_closed()
            self.observations["large_ndjson_http1_chunk_bytes_max"] = largest
            self.observations["large_ndjson_http1_chunks"] = chunk_count
        else:
            async with self.client.stream(
                "GET", path + "/rows/stream", headers=self.auth
            ) as response:
                assert response.status_code == 200
                async for chunk in response.aiter_raw():
                    consume(chunk)
            self.observations["http1_chunk_framing"] = "Skipped: loopback plain HTTP is required"
        assert rows == count and not pending and total > 16 * 1024**2
        self.observations["large_ndjson_export_bytes"] = total
        if self.database is not None:
            count_in_db = await self.database.fetchval(
                "SELECT count(*) FROM stream_writer.rows WHERE upload_id=$1", upload_id
            )
            assert count_in_db == count
        await self.slow_page_readers(upload_id)
        self.cases.append("page_cap_16mib_large_unicode_precise_stream_http1_chunks_128kib")

    async def slow_page_readers(self, upload_id):
        """Smoke-check four slow readers; Docker/VM proxies may buffer their bodies."""
        parsed = urlsplit(self.base_url)
        if parsed.scheme != "http":
            self.observations["slow_page_readers"] = "Skipped: loopback plain HTTP is required"
            return

        connections = []
        target = parsed.path.rstrip("/") + self.path(upload_id) + "/rows?limit=20"
        try:
            # Each response is about 14 MiB. Small receive windows slow consumers,
            # but a proxy can still buffer the whole body before forwarding it.
            for _ in range(4):
                reader, writer = await asyncio.open_connection(
                    parsed.hostname, parsed.port or 80, limit=4096
                )
                connections.append((reader, writer))
                writer.get_extra_info("socket").setsockopt(
                    socket.SOL_SOCKET, socket.SO_RCVBUF, 4096
                )
                writer.write(
                    (
                        f"GET {target} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                        f"Authorization: Bearer {self.token}\r\nConnection: close\r\n\r\n"
                    ).encode("ascii")
                )
                await writer.drain()
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 30)
                assert head.split(b"\r\n", 1)[0].split()[1] == b"200", head[:400]

            await asyncio.sleep(0.1)
            started = monotonic()
            async with asyncio.timeout(2):
                lookup = await self.client.get(self.path(upload_id), headers=self.auth)
            elapsed = monotonic() - started
            expect(lookup, 200, "receipt lookup while four page consumers are stalled")
            assert elapsed < 2
            observation = {
                "simultaneous_slow_readers": 4,
                "service_pool_connections": 4,
                "page_rows_per_reader": 20,
                "socket_receive_buffer_requested_bytes": 4096,
                "asyncio_reader_limit_bytes": 4096,
                "server_write_blocking_guaranteed": False,
                "fifth_receipt_lookup_seconds": elapsed,
            }
            if self.database is not None:
                # Record this only: another test service can use the same app name.
                observation["idle_in_transaction_connections"] = await self.database.fetchval(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname=current_database() "
                    "AND application_name='stream_writer_benchmark' "
                    "AND state='idle in transaction'"
                )
            self.observations["slow_page_readers"] = observation
        finally:
            for _, writer in connections:
                writer.close()
            await asyncio.gather(
                *(writer.wait_closed() for _, writer in connections), return_exceptions=True
            )

        async with asyncio.timeout(5):
            lookup = await self.client.get(self.path(upload_id), headers=self.auth)
        expect(lookup, 200, "receipt remains readable after closing slow page consumers")

    async def invalid_streams_and_retry(self):
        invalid = (
            b"",
            b"\n",
            b" \t\n",
            b"{}\n\n",
            b"[]\n",
            b"null\n",
            b"true\n",
            b"1\n",
            b'{"x":}\n',
            b'{"x":NaN}\n',
            b'{"x":Infinity}\n',
            b'{"x":1,"x":2}\n',
            b'{"nested":{"x":1,"x":2}}\n',
            b'{"x":1,"\\u0078":2}\n',
            b'{"text":"\xff"}\n',
            rb'{"x":"\u0000"}' + b"\n",
            rb'{"\u0000":1}' + b"\n",
            rb'{"x":"\ud800"}' + b"\n",
            rb'{"x":"\udfff"}' + b"\n",
            rb'{"\ud800":1}' + b"\n",
            b"{}\r{}\n",
            b'{"x":1e9999999999999999999999999}\n',
        )
        for body in invalid:
            upload_id = self.new_id()
            response = await self.put(upload_id, body, 400)
            assert response.json()["error"] == "invalid_stream", response.text
            assert response.json()["upload_id"] == str(upload_id)
            await self.assert_absent(upload_id)
        oversized_id = self.new_id()
        response = await self.put(oversized_id, b'{"payload":"' + b"a" * (1024**2) + b'"}\n', 413)
        assert response.json()["error"] == "line_too_large"
        await self.assert_absent(oversized_id)

        upload_id = self.new_id()
        prefix = b'{"payload":"' + b"a" * (64 * 1024) + b'"}\n'

        async def bad_tail():
            for _ in range(32):
                yield prefix
            yield b'{"unfinished":\n'

        response = await self.put(upload_id, bad_tail(), 400)
        assert response.json()["error"] == "invalid_stream"
        await self.assert_absent(upload_id)
        retry = await self.put(upload_id, b'{"retry":true}\n')
        assert retry.json()["row_count"] == 1 and retry.json()["reused"] is False
        self.cases.append("strict_json_utf8_duplicates_limits_malformed_tail_rollback_retry")

    async def small_limits(self):
        """For an instance configured with line=64, body=128 and idle timeout=0.2s."""
        line = b'{"x":"' + b"a" * 56 + b'"}'
        assert len(line) == 64
        for ending in (b"\r\n", b"\r"):
            upload_id = self.new_id()
            body = line + ending
            receipt = (await self.put(upload_id, body)).json()
            assert receipt["row_count"] == 1 and receipt["byte_count"] == len(body)
            assert receipt["sha256"] == hashlib.sha256(body).hexdigest()
            page = expect(
                await self.client.get(self.path(upload_id) + "/rows", headers=self.auth),
                200,
                "exact line boundary is readable",
            )
            assert page.json()["rows"] == [{"row_number": 1, "data": {"x": "a" * 56}}]
        upload_id = self.new_id()
        exact_body = b"{}\n" * 42 + b"{}"
        assert len(exact_body) == 128
        receipt = (await self.put(upload_id, exact_body)).json()
        assert receipt["row_count"] == 43 and receipt["byte_count"] == 128
        assert receipt["sha256"] == hashlib.sha256(exact_body).hexdigest()
        self.cases.append("small_limits_exact_crlf_line64_final_cr_body128")

        line_id = self.new_id()
        response = await self.put(line_id, line[:-2] + b'a"}\n', 413)
        assert response.json()["error"] == "line_too_large", response.text
        await self.assert_absent(line_id)
        for chunked in (True, False):
            upload_id = self.new_id()
            oversized = b"{}\n" * 43
            assert len(oversized) == 129

            async def chunks(data=oversized):
                for start in range(0, len(data), 5):
                    yield data[start : start + 5]

            response = await self.put(upload_id, chunks() if chunked else oversized, 413)
            if chunked:
                assert response.json()["error"] == "upload_too_large", response.text
            else:
                assert "detail" in response.json(), response.text
            await self.assert_absent(upload_id)
        self.cases.append("small_limits_line65_and_chunked_known_length_body129_rollback")

        parsed = urlsplit(self.base_url)
        assert parsed.scheme == "http", "limits-only timeout probe requires local plain HTTP"
        upload_id = self.new_id()
        reader, writer = await asyncio.open_connection(parsed.hostname, parsed.port or 80)
        target = parsed.path.rstrip("/") + self.path(upload_id)
        writer.write(
            (
                f"PUT {target} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                f"Authorization: Bearer {self.token}\r\nContent-Type: application/x-ndjson\r\n"
                'Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\n{"x":\r\n'
            ).encode("ascii")
        )
        await writer.drain()
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            lines = head.decode("iso-8859-1").split("\r\n")
            assert lines[0].split()[1] == "408", lines[0]
            headers = {
                key.lower(): value.strip()
                for key, value in (line.split(":", 1) for line in lines[1:] if ":" in line)
            }
            if "content-length" in headers:
                body = await asyncio.wait_for(reader.readexactly(int(headers["content-length"])), 5)
            else:
                assert headers.get("transfer-encoding") == "chunked", headers
                parts = []
                while True:
                    size = int((await asyncio.wait_for(reader.readuntil(b"\r\n"), 5)).strip(), 16)
                    if not size:
                        assert await reader.readexactly(2) == b"\r\n"
                        break
                    parts.append(await asyncio.wait_for(reader.readexactly(size), 5))
                    assert await reader.readexactly(2) == b"\r\n"
                body = b"".join(parts)
            assert json.loads(body)["error"] == "stream_timeout", body
            await self.schemas(
                httpx.Response(
                    408,
                    headers=headers,
                    content=body,
                    request=httpx.Request("PUT", self.base_url + self.path(upload_id)),
                )
            )
        finally:
            writer.close()
            await writer.wait_closed()
        await self.assert_absent(upload_id)
        receipt = (await self.put(upload_id, b'{"retry":true}\n')).json()
        assert receipt["row_count"] == 1 and receipt["reused"] is False
        self.cases.append("small_limits_idle_stream_timeout408_rollback_retry")

    async def database_command_timeout(self):
        if self.database is None:
            self.observations["database_command_timeout"] = "Skipped: admin DSN is required"
            return
        upload_id = self.new_id()
        async with self.database.transaction():
            await self.database.execute("LOCK TABLE stream_writer.uploads IN ACCESS EXCLUSIVE MODE")
            started = monotonic()
            # Exercise lookup: both implementations promise database_unavailable
            # here. Python currently classifies the analogous PUT timeout as408.
            async with asyncio.timeout(2):
                response = await self.client.get(self.path(upload_id), headers=self.auth)
            elapsed = monotonic() - started
            expect(response, 503, "blocked lookup must obey command timeout")
            assert response.json()["error"] == "database_unavailable", response.text
            assert response.json()["upload_id"] == str(upload_id)
            assert elapsed < 2
        await self.assert_absent(upload_id)
        receipt = (await self.put(upload_id, b'{"after_lock":true}\n')).json()
        assert receipt["row_count"] == 1 and receipt["reused"] is False
        self.observations["blocked_lookup_elapsed_seconds"] = elapsed
        self.cases.append("database_command_timeout503_releases_connection_no_write_side_effects")

    async def in_progress(self):
        upload_id = self.new_id()
        ready = asyncio.Event()
        release = asyncio.Event()
        body = b'{"payload":"' + b"a" * 65536 + b'"}\n'

        async def held_body():
            yield body
            ready.set()
            await release.wait()

        task = asyncio.create_task(self.put(upload_id, held_body()))
        try:
            await asyncio.wait_for(ready.wait(), 10)
            await asyncio.sleep(0.1)
            response = None
            for _ in range(30):
                response = await self.client.put(
                    self.path(upload_id), headers=self.ndjson, content=body
                )
                if response.status_code == 409:
                    break
                if response.status_code not in (503,):
                    raise AssertionError(
                        ("held upload failed to keep its lock", response.status_code, response.text)
                    )
                await asyncio.sleep(0.03)
            assert response is not None and response.status_code == 409, "No concurrent 409"
            assert response.json()["error"] == "upload_in_progress", response.text
            expect(
                await self.client.get(self.path(upload_id), headers=self.auth),
                404,
                "uncommitted receipt invisible",
            )
        finally:
            release.set()
        created = await asyncio.wait_for(task, 10)
        assert created.json()["byte_count"] == len(body)
        self.cases.append("in_progress_lock_and_uncommitted_receipt_visibility")

    async def disconnect(self):
        parsed = urlsplit(self.base_url)
        if parsed.scheme != "http":
            self.observations["disconnect"] = "Skipped: raw disconnect test requires loopback HTTP"
            return
        upload_id = self.new_id()
        reader, writer = await asyncio.open_connection(parsed.hostname, parsed.port or 80)
        path = (parsed.path.rstrip("/") + self.path(upload_id)) or "/"
        writer.write(
            (
                f"PUT {path} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                f"Authorization: Bearer {self.token}\r\nContent-Type: application/x-ndjson\r\n"
                "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            ).encode("ascii")
        )
        line = b'{"value":"' + b"x" * 4096 + b'"}\n'
        chunk = line * 256
        writer.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.close()
        await writer.wait_closed()
        for attempt in range(50):
            await asyncio.sleep(0.02)
            if self.database is not None:
                pending = await self.database.fetchval(
                    "SELECT EXISTS(SELECT FROM pg_locks l JOIN pg_stat_activity a USING(pid) "
                    "WHERE l.locktype='advisory' AND a.state <> 'idle' "
                    "AND a.usename <> current_user)"
                )
                if pending and attempt < 49:
                    continue
            await self.assert_absent(upload_id)
            break
        retry = await self.put(upload_id, b'{"after_disconnect":true}\n')
        assert retry.json()["row_count"] == 1 and retry.json()["reused"] is False
        self.cases.append("interrupted_http_body_rolls_back_and_releases_connection")
        del reader

    async def cleanup(self):
        if self.database is not None and self.ids:
            async with self.database.transaction():
                await self.database.execute(
                    "DELETE FROM stream_writer.rows WHERE upload_id=ANY($1::uuid[])", self.ids
                )
                await self.database.execute(
                    "DELETE FROM stream_writer.uploads WHERE upload_id=ANY($1::uuid[])", self.ids
                )


async def main(args):
    base_url = os.environ["WRITER_TEST_API_URL"].rstrip("/")
    token = os.environ["WRITER_API_TOKEN"]
    script = Path(__file__).resolve()
    candidates = (
        script.parent.parent / "openapi.json",
        script.parent / "go-postgres-writer" / "openapi.json",
    )
    contract_path = next((path for path in candidates if path.is_file()), None)
    assert contract_path is not None, "Place this script in go-postgres-writer/tests"
    schemas = ResponseSchemas(json.loads(contract_path.read_text()), base_url)
    database = None
    if dsn := os.environ.get("WRITER_TEST_DATABASE_URL"):
        import asyncpg

        database = await asyncpg.connect(dsn, command_timeout=30)
    try:
        async with httpx.AsyncClient(
            base_url=base_url,
            timeout=30,
            trust_env=False,
            event_hooks={"response": [schemas]},
        ) as client:
            check = ContractCheck(client, base_url, token, schemas, database)
            try:
                served_contract = expect(await client.get("/openapi.json"), 200, "OpenAPI").json()
                assert served_contract == schemas.document, (
                    "Served OpenAPI differs from the bundled contract"
                )
                tests = (
                    (check.small_limits, check.database_command_timeout)
                    if args.limits_only
                    else (
                        check.health_and_openapi,
                        check.uuid_representations,
                        check.headers,
                        check.readback_and_replay,
                        check.large_page_and_wire_stream,
                        check.invalid_streams_and_retry,
                        check.in_progress,
                        check.disconnect,
                    )
                )
                for test in tests:
                    await test()
                    print(f"PASS {check.cases[-1]}", flush=True)
                result = {
                    "passed": True,
                    "cases": check.cases,
                    "case_groups": len(check.cases),
                    "generated_upload_ids": len(check.ids),
                    "database_verification": database is not None,
                    "limits_only": args.limits_only,
                    "json_schema_validated_responses": schemas.checked_json_responses,
                    "observations": check.observations,
                }
            finally:
                await check.cleanup()
        if args.output:
            args.output.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, indent=2), flush=True)
    finally:
        if database is not None:
            await database.close()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O: contract checks require assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--limits-only",
        action="store_true",
        help="Test a separate instance with line64/body128/readtimeout0.2s/dbcommandtimeout0.2s",
    )
    asyncio.run(main(parser.parse_args()))
