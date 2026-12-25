# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `Gateway`: an ASGI application that transcodes HTTP/JSON to gRPC (`grpc.aio`) from
  `google.api.http` annotations, read at run time from descriptor sets or generated `*_pb2` modules.
- Full `google.api.http` support: every verb, `custom`, `body`, `response_body`,
  `additional_bindings`, custom verbs, nested and multi-segment path variables; service-config rules
  with `load_http_rules()`.
- Query parameter binding for scalars, enums, repeated fields, maps, nested messages and well-known types.
- Unary, server, client and full-duplex bidirectional streaming over newline-delimited JSON.
- Upstream calls are cancelled when the HTTP client disconnects.
- `google.api.HttpBody` uploads and streamed downloads; `application/x-protobuf` responses.
- `google.rpc.Status` error bodies with details, gRPC-to-HTTP status mapping, `x-http-code` override.
- Header mapping compatible with grpc-gateway, `Grpc-Timeout` deadlines, request size limit,
  HTTP trailers through the ASGI `http.response.trailers` extension.
- Go compatibility: `update_mask` inferred on `PATCH`, form-`POST` fallback and
  `X-HTTP-Method-Override`, `501` with `Allow` for other methods, repeated path variables, the Go
  verb rule, `WWW-Authenticate` on `UNAUTHENTICATED`, first-JSON-value bodies, `400` for missing
  proto2 `required` fields and unknown enum names in parameters.
- Mounting in FastAPI, Starlette, Litestar and Django (`fallback=`), tested in `tests/test_frameworks.py`.
- `load_balancing_policy`, validated at start-up.
- `conformance/run.sh`: Go grpc-gateway's integration suite against uvicorn and Hypercorn (27/29;
  the two failures need HTTP/1.1 trailers), `conformance/go_examples.py` for the 18 example
  services Go's suite does not cover (helloworld included), and `conformance/browser.sh` for Go's
  browser tests (`swagger-client` in Chromium).
- Unset message fields print as `null`, as Go's `protojson` with `EmitUnpopulated`.
