"""End-to-end: HTTP request -> Gateway (ASGI) -> gRPC LibraryService, as the Java integration tests."""

from __future__ import annotations

import asyncio
import json

from example.v1 import library_pb2


class TestUnary:
    async def test_get_book_returns_json_with_metadata(self, client):
        r = await client.get("/v1/shelves/1/books/1")
        assert r.status_code == 200
        assert r.headers["content-type"] == "application/json"
        assert r.headers["grpc-metadata-x-served-by"] == "library"
        book = r.json()
        assert (book["title"], book["pageCount"], book["genre"]) == ("Dune", 412, "FICTION")
        assert "author" in book

    async def test_missing_book_returns_status_with_details(self, client):
        r = await client.get("/v1/shelves/9/books/9")
        assert r.status_code == 404
        status = r.json()
        assert status["code"] == 5
        assert "not found" in status["message"]
        assert status["details"][0]["@type"] == "type.googleapis.com/google.rpc.ErrorInfo"
        assert status["details"][0]["reason"] == "BOOK_NOT_FOUND"

    async def test_response_body_field(self, client):
        r = await client.get("/v1/shelves/1/books/1/title")
        assert (r.status_code, r.text) == (200, '"Dune"')

    async def test_body_field_and_x_http_code_override(self, client):
        r = await client.post("/v1/shelves/2/books", content='{"title":"New","pageCount":10}')
        assert r.status_code == 201
        assert "grpc-metadata-x-http-code" not in r.headers
        assert r.json()["name"].startswith("shelves/2/books/")

    async def test_upstream_invalid_argument_is_400(self, client):
        r = await client.post("/v1/shelves/2/books", content="{}")
        assert r.status_code == 400
        assert r.json() == {"code": 3, "message": "title is required", "details": []}

    async def test_nested_path_variable_merges_into_body_field(self, client):
        r = await client.patch("/v1/shelves/1/books/2", content='{"pageCount":400}')
        assert r.status_code == 200, r.text
        assert (r.json()["pageCount"], r.json()["author"]) == (400, "Carl Sagan")

    async def test_custom_verb_and_wrong_method_is_501(self, client):
        ok = await client.post("/v1/shelves/1/books/1:archive", content="{}")
        assert ok.status_code == 200, ok.text
        assert "archived" in ok.text
        wrong = await client.put("/v1/shelves/1/books/1:archive", content="{}")
        assert wrong.status_code == 501
        assert "POST" in wrong.headers["allow"]
        assert wrong.json()["code"] == 12

    async def test_additional_binding_with_repeated_enum_query(self, client):
        r = await client.get("/v1/books?genres=SCIENCE&page_size=5")
        assert r.status_code == 200
        assert [b["title"] for b in r.json()["books"]] == ["Cosmos"]

    async def test_empty_response_is_empty_object(self, client, upstream):
        await client.post("/v1/shelves/7/books", content='{"title":"Temp"}')
        name = next(n for n in upstream[1].books if n.startswith("shelves/7/"))
        r = await client.delete(f"/v1/{name}")
        assert (r.status_code, r.text) == (200, "{}")

    async def test_protobuf_accept_returns_binary(self, client):
        r = await client.get("/v1/shelves/1/books/1", headers={"accept": "application/x-protobuf"})
        assert r.headers["content-type"] == "application/x-protobuf"
        assert library_pb2.Book.FromString(r.content).title == "Dune"

    async def test_accept_quality_values(self, client):
        r = await client.get(
            "/v1/shelves/1/books/1", headers={"accept": "application/json, application/x-protobuf;q=0.1"}
        )
        assert r.headers["content-type"] == "application/json"

    async def test_protobuf_request_body(self, client):
        body = library_pb2.EchoMessage(id="p", num=9).SerializeToString()
        r = await client.post("/v1/echo", content=body, headers={"content-type": "application/x-protobuf"})
        assert (r.json()["id"], r.json()["num"]) == ("p", "9")

    async def test_unbound_method_posts_to_service_path(self, client):
        r = await client.post("/example.v1.LibraryService/Unannotated", content='{"id":"u"}')
        assert (r.status_code, r.json()["id"]) == (200, "u")

    async def test_unknown_path_is_404(self, client):
        r = await client.get("/nope")
        assert r.status_code == 404
        assert r.json()["message"] == "Not Found"


class TestBinding:
    async def test_query_covers_all_field_kinds(self, client):
        r = await client.get(
            "/v1/echo/abc%2Fdef?num=-42&flag=true&genre=SCIENCE&values=1&values=2&labels%5Bk%5D=v"
            "&ts=2024-01-02T03:04:05Z&nested.value=x&nested.amount=7&ratio=1.5&blob=aGk%3D&opt=o&a=z&unknown=ignored"
        )
        assert r.status_code == 200, r.text
        m = r.json()
        assert m["id"] == "abc/def"
        assert (m["num"], m["flag"], m["genre"], m["values"]) == ("-42", True, "SCIENCE", [1, 2])
        assert m["labels"] == {"k": "v"}
        assert m["ts"] == "2024-01-02T03:04:05Z"
        assert m["nested"] == {"value": "x", "amount": "7"}
        assert (m["ratio"], m["blob"], m["opt"], m["a"]) == (1.5, "aGk=", "o", "z")

    async def test_path_variable_wins_over_query(self, client):
        r = await client.get("/v1/echo/fromPath?id=fromQuery")
        assert r.json()["id"] == "fromPath"

    async def test_body_star_ignores_query(self, client):
        r = await client.post("/v1/echo?num=5", content='{"id":"x","num":"3"}')
        assert r.json()["num"] == "3"

    async def test_repeated_path_variable_splits_on_commas(self, client):
        r = await client.get("/v1/echo/a/values/1,2,3")
        assert r.status_code == 200, r.text
        assert r.json()["values"] == [1, 2, 3]

    async def test_invalid_input_is_400(self, client):
        responses = [
            await client.get("/v1/echo/x?num=1&num=2"),
            await client.get("/v1/echo/x?num=abc"),
            await client.get("/v1/echo/x?a=1&b=2"),
            await client.get("/v1/echo/x?flag=maybe"),
            await client.post("/v1/echo", content="{not json"),
            await client.get("/v1/echo/x", headers={"grpc-timeout": "soon"}),
            await client.get("/v1/echo/%zz"),
        ]
        for r in responses:
            assert r.status_code == 400, r.text
            assert r.json()["code"] == 3

    async def test_oversized_body_is_413(self, client):
        r = await client.post("/v1/echo", content='{"id":"' + "x" * 70 * 1024 + '"}')
        assert r.status_code == 413
        assert r.json()["code"] == 8

    async def test_patch_infers_update_mask(self, client):
        r = await client.patch("/v1/shelves/1/books/1", content='{"tags":[]}')
        assert r.status_code == 200, r.text
        assert (r.json()["tags"], r.json()["title"]) == ([], "Dune")

    async def test_form_post_falls_back_to_get(self, client):
        r = await client.post(
            "/v1/echo/abc?flag=true", content="num=7", headers={"content-type": "application/x-www-form-urlencoded"}
        )
        assert r.status_code == 200, r.text
        assert (r.json()["id"], r.json()["num"], r.json()["flag"]) == ("abc", "7", True)

    async def test_method_override_on_form_post(self, client):
        r = await client.post(
            "/v1/shelves/1/books/1:archive",
            content="",
            headers={"content-type": "application/x-www-form-urlencoded", "x-http-method-override": "POST"},
        )
        assert r.status_code == 200, r.text


class TestHeaders:
    async def test_forwards_headers_as_metadata(self, client):
        r = await client.get(
            "/v1/echo/h",
            headers={
                "grpc-metadata-custom": "c1",
                "authorization": "Bearer t",
                "x-forwarded-for": "10.0.0.1",
                "x-not-forwarded": "n",
                "te": "trailers",
            },
        )
        md = r.json()["metadata"]
        assert md["custom"] == "c1"
        assert md["authorization"] == "Bearer t"
        assert md["grpcgateway-authorization"] == "Bearer t"
        assert md["x-forwarded-for"] == "10.0.0.1, 127.0.0.1"
        assert md["x-forwarded-host"] == "127.0.0.1:8080"
        assert "grpcgateway-user-agent" in md
        assert "x-not-forwarded" not in md
        assert "te" not in md

    async def test_rejects_spoofed_gateway_keys(self, client):
        r = await client.get(
            "/v1/echo/s",
            headers={
                "grpc-metadata-authorization": "x",
                "grpc-metadata-grpcgateway-cookie": "y",
                "grpc-metadata-x-forwarded-for": "6.6.6.6",
            },
        )
        md = r.json()["metadata"]
        assert "authorization" not in md
        assert "grpcgateway-cookie" not in md
        assert md["x-forwarded-for"] == "127.0.0.1"

    async def test_trailers_only_when_requested(self, client):
        with_te = await client.get("/v1/shelves/1/books/1", headers={"te": "trailers"})
        without = await client.get("/v1/shelves/1/books/1")
        assert with_te.headers["grpc-trailer-x-trailer-info"] == "done"
        assert "grpc-trailer-x-trailer-info" not in without.headers


class TestStreaming:
    async def test_server_stream_is_ndjson(self, client):
        r = await client.get("/v1/shelves/1/books:stream")
        lines = r.text.splitlines()
        assert r.status_code == 200
        assert len(lines) >= 2
        assert all("result" in json.loads(line) for line in lines)

    async def test_mid_stream_error_is_last_line(self, client):
        r = await client.get("/v1/shelves/broken/books:stream")
        assert r.status_code == 200
        assert json.loads(r.text.splitlines()[-1])["error"]["code"] == 15

    async def test_client_streaming(self, client):
        r = await client.post("/v1/books:upload", content='{"title":"a"}\n{"title":"b"}\n{"title":"c"}')
        assert r.status_code == 200, r.text
        assert r.json()["count"] == 3

    async def test_client_streaming_invalid_json_is_400(self, client):
        r = await client.post("/v1/books:upload", content='{"title":"a"} {oops')
        assert r.status_code == 400, r.text
        assert r.json()["code"] == 3

    async def test_bidi(self, client):
        r = await client.post("/v1/chat", content='{"text":"hi"} {"text":"yo"}')
        assert r.text.splitlines() == ['{"result":{"text":"HI"}}', '{"result":{"text":"YO"}}']

    async def test_empty_client_stream_is_zero_messages(self, client):
        r = await client.post("/v1/chat", content="")
        assert (r.status_code, r.text) == (200, "")

    async def test_http_body_stream(self, client):
        r = await client.get("/v1/files/docs/a%2Fb.txt")
        assert r.status_code == 200
        assert r.headers["content-type"] == "text/plain"
        assert r.text == "file docs/a%2Fb.txt\nsecond chunk\n"


class TestTrailers:
    """Real HTTP trailers, on servers that offer the ASGI ``http.response.trailers`` extension."""

    @staticmethod
    async def call(gateway, path: str, te: bool) -> list[dict]:
        sent: list[dict] = []
        scope = {
            "type": "http",
            "method": "GET",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [(b"host", b"t")] + ([(b"te", b"trailers")] if te else []),
            "extensions": {"http.response.trailers": {}},
            "client": ("127.0.0.1", 1),
        }
        messages = iter([{"type": "http.request", "body": b"", "more_body": False}])

        async def receive():
            try:
                return next(messages)
            except StopIteration:
                await asyncio.Event().wait()

        async def send(message):
            sent.append(message)

        await gateway(scope, receive, send)
        return sent

    async def test_unary_trailers_sent_as_trailers(self, gateway):
        sent = await self.call(gateway, "/v1/shelves/1/books/1", te=True)
        start, *_, trailers = sent
        assert start["trailers"] is True
        assert (b"trailer", b"Grpc-Trailer-x-trailer-info") in start["headers"]
        assert trailers == {
            "type": "http.response.trailers",
            "headers": [(b"grpc-trailer-x-trailer-info", b"done")],
            "more_trailers": False,
        }

    async def test_no_trailers_without_te(self, gateway):
        sent = await self.call(gateway, "/v1/shelves/1/books/1", te=False)
        assert "trailers" not in sent[0]
        assert all(m["type"] != "http.response.trailers" for m in sent)

    async def test_stream_announces_and_sends_trailers(self, gateway):
        sent = await self.call(gateway, "/v1/shelves/1/books:stream", te=True)
        assert sent[0]["trailers"] is True
        assert sent[-1]["type"] == "http.response.trailers"


class TestHardening:
    async def test_deeply_nested_body_is_400(self, client):
        r = await client.post("/v1/shelves/1/books", content=b"[" * 60_000)
        assert r.status_code == 400

    async def test_client_stream_in_tiny_chunks(self, client):
        async def body():
            payload = b'{"text":"' + b"x" * 50_000 + b'"}{"text":"y"}'
            for i in range(0, len(payload), 64):
                yield payload[i : i + 64]

        r = await client.post("/v1/chat", content=body())
        assert r.status_code == 200, r.text
        assert r.text.count('"result"') == 2

    async def test_header_values_from_upstream_are_sanitised(self):
        from grpc_gateway.gateway import _encode_headers

        assert _encode_headers([("www-authenticate", "bad\r\nSet-Cookie: x=1 令牌")]) == [
            (b"www-authenticate", b"badSet-Cookie: x=1 ??")
        ]


class TestUnpopulatedFields:
    async def test_unset_message_fields_print_as_null_like_go(self, client):
        # Go's default marshaler (protojson EmitUnpopulated) prints them; swagger clients expect the keys.
        r = await client.get("/v1/shelves/1/books/1")
        assert r.json()["published"] is None
