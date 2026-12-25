"""Exercises, over HTTP, every binding of the Go grpc-gateway example services that Go's own
integration suite does not cover (Go has no server for them), as conformance/GoExamples.java does
for the Java gateway.

An echo server built from the descriptors answers every method: the request itself when the response
has the same type, otherwise a response with the request's same-named fields. Arg: the descriptor set.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import sys

import grpc
import httpx
from google.api import annotations_pb2, http_pb2
from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory
from google.protobuf.descriptor import Descriptor, FieldDescriptor, MethodDescriptor

from grpc_gateway import Gateway

PKG = "grpc.gateway.examples.internal.proto.examplepb."
COVERED_BY_GO_SUITE = {
    PKG + n
    for n in (
        "EchoService",
        "UnannotatedEchoService",
        "StreamService",
        "ABitOfEverythingService",
        "FlowCombination",
        "ExcessBodyService",
        "NonStandardService",
        "ResponseBodyService",
    )
}
VARIABLE = re.compile(r"\{([^}=]+)(=([^}]*))?}")

failures: list[str] = []
checks = 0


def expect(what: str, ok: bool, r: httpx.Response) -> None:
    global checks
    checks += 1
    if not ok:
        failures.append(f"{what}  (got {r.status_code} {r.text})")


def same_json(what: str, r: httpx.Response, expected: str) -> None:
    ok = r.status_code == 200 and _parse(r.text) == json.loads(expected)
    expect(f"{what} = {expected}", ok, r)


def _parse(text: str):
    try:
        return json.loads(text)
    except ValueError:
        return None


def obj(r: httpx.Response) -> dict:
    value = _parse(r.text)
    return value if isinstance(value, dict) else {}


# ------------------------------------------------------------------ echo server


def convert(request, out: Descriptor, pool):
    cls = message_factory.GetMessageClass(out)
    if request.DESCRIPTOR is out:
        return request
    message = cls()
    if out.full_name == "grpc.gateway.examples.internal.helloworld.HelloReply":
        # Greeter replies with a string: put the request it received there, so the HTTP side can check it.
        message.message = json.dumps(json_format.MessageToDict(request, descriptor_pool=pool), sort_keys=True)
        return message
    with contextlib.suppress(json_format.ParseError):
        json_format.ParseDict(
            json_format.MessageToDict(request, descriptor_pool=pool),
            message,
            ignore_unknown_fields=True,
            descriptor_pool=pool,
        )
    return message


def handler(m: MethodDescriptor, pool) -> grpc.RpcMethodHandler:
    out = m.output_type
    req_cls = message_factory.GetMessageClass(m.input_type)
    kwargs = {"request_deserializer": req_cls.FromString, "response_serializer": lambda msg: msg.SerializeToString()}
    if m.client_streaming and m.server_streaming:

        async def bidi(requests, context):
            async for request in requests:
                yield convert(request, out, pool)

        return grpc.stream_stream_rpc_method_handler(bidi, **kwargs)
    if m.client_streaming:

        async def client(requests, context):
            last = message_factory.GetMessageClass(out)()
            async for request in requests:
                last = convert(request, out, pool)
            return last

        return grpc.stream_unary_rpc_method_handler(client, **kwargs)
    if m.server_streaming:

        async def server(request, context):
            yield convert(request, out, pool)
            yield convert(request, out, pool)

        return grpc.unary_stream_rpc_method_handler(server, **kwargs)

    async def unary(request, context):
        return convert(request, out, pool)

    return grpc.unary_unary_rpc_method_handler(unary, **kwargs)


# ------------------------------------------------------------------ generic binding check


def rules(m: MethodDescriptor, unbound: bool) -> list[http_pb2.HttpRule]:
    opts = m.GetOptions()
    if not opts.HasExtension(annotations_pb2.http):
        return [http_pb2.HttpRule()] if unbound else []
    rule = opts.Extensions[annotations_pb2.http]
    return [rule, *rule.additional_bindings]


def field_at(type_: Descriptor, path: str) -> FieldDescriptor:
    f = None
    current = type_
    for name in path.split("."):
        f = current.fields_by_name[name]
        current = f.message_type
    return f


def sample(type_: Descriptor, path: str, pattern: str | None) -> str:
    f = field_at(type_, path)
    if (
        f.message_type is not None
        and f.message_type.full_name.startswith("google.protobuf.")
        and "value" in (f.message_type.fields_by_name)
    ):
        f = f.message_type.fields_by_name["value"]  # wrapper types bind like the value they wrap
    if f.type == FieldDescriptor.TYPE_BYTES:
        return "aGk="
    if f.type == FieldDescriptor.TYPE_ENUM:
        return f.enum_type.values[-1].name
    if f.cpp_type in (
        FieldDescriptor.CPPTYPE_INT32,
        FieldDescriptor.CPPTYPE_INT64,
        FieldDescriptor.CPPTYPE_UINT32,
        FieldDescriptor.CPPTYPE_UINT64,
    ):
        return "7"
    if f.cpp_type in (FieldDescriptor.CPPTYPE_FLOAT, FieldDescriptor.CPPTYPE_DOUBLE):
        return "1.5"
    if f.type == FieldDescriptor.TYPE_BOOL:
        return "true"
    return pattern.replace("**", "a/b").replace("*", "x") if pattern and "/" in pattern else "x1"


def minimal(type_: Descriptor) -> dict:
    """A JSON object with every proto2 ``required`` field set, recursively."""
    out = {}
    for f in type_.fields:
        if f.is_required:
            out[f.json_name] = minimal(f.message_type) if f.message_type else sample(type_, f.name, None)
    return out


async def check_binding(client: httpx.AsyncClient, m: MethodDescriptor, rule: http_pb2.HttpRule) -> None:
    kind = rule.WhichOneof("pattern")
    verb = rule.custom.kind if kind == "custom" else (kind or "post").upper()
    template = (
        rule.custom.path
        if kind == "custom"
        else getattr(rule, kind)
        if kind
        else (f"/{m.containing_service.full_name}/{m.name}")
    )
    sent = {}

    def fill(match: re.Match) -> str:
        value = sample(m.input_type, match.group(1), match.group(3))
        sent[match.group(1)] = value
        return value

    path = VARIABLE.sub(fill, template)
    has_body = bool(rule.body) or kind is None
    body_type = m.input_type if rule.body in ("", "*") else m.input_type.fields_by_name[rule.body].message_type
    where = f"{m.full_name} {verb} {template}"
    r = await client.request(verb, path, content=json.dumps(minimal(body_type)) if has_body else None)
    expect(f"{where} -> 200", r.status_code == 200, r)
    if r.status_code != 200 or m.server_streaming or m.output_type is not m.input_type or rule.response_body:
        return
    echoed = obj(r)
    for name, value in sent.items():
        node, current = echoed, m.input_type
        for part in name.split("."):
            f = current.fields_by_name[part]
            node = node.get(f.json_name) if isinstance(node, dict) else None
            current = f.message_type
        expect(f"{where} echoes {name}", node is not None and str(node).lower() == value.lower(), r)


# ------------------------------------------------------------------ value-level checks


async def specific_checks(c: httpx.AsyncClient, service: str) -> None:
    if service == "WrappersService":
        every = (
            '{"stringValue":"s","int32Value":-1,"int64Value":"-2","floatValue":1.5,"doubleValue":2.5,'
            '"boolValue":true,"uint32Value":3,"uint64Value":"4","bytesValue":"aGk="}'
        )
        same_json("wrappers echo every type", await c.post("/v1/example/wrappers", content=every), every)
        # As Go's protojson EmitUnpopulated: unset message fields, wrappers included, print as null.
        names = ("string", "int32", "int64", "float", "double", "bool", "uint32", "uint64", "bytes")
        empty = json.dumps({f"{t}Value": None for t in names})
        same_json("wrappers left empty print as null", await c.post("/v1/example/wrappers", content="{}"), empty)
        for path, sent, got in [
            ("/v1/testString", '"foo"', '"foo"'),
            ("/v1/testInt32", "-5", "-5"),
            ("/v1/testInt64", '"9007199254740993"', '"9007199254740993"'),
            ("/v1/testInt64", "5", '"5"'),
            ("/v1/testFloat", "1.5", "1.5"),
            ("/v1/testDouble", "2.25", "2.25"),
            ("/v1/testBool", "true", "true"),
            ("/v1/testUint32", "4294967295", "4294967295"),
            ("/v1/testUint64", '"18446744073709551615"', '"18446744073709551615"'),
            ("/v1/testBytes", '"aGk="', '"aGk="'),
            ("/v1/testEmpty", "{}", "{}"),
        ]:
            same_json(f"{path} body {sent}", await c.post(path, content=sent), got)
        bad = await c.post("/v1/testInt32", content='"x"')
        expect("Int32Value rejects a non-number -> 400", bad.status_code == 400, bad)
    elif service == "OpaqueEcommerceService":
        update = await c.patch(
            "/v1/products/p1", content='{"name":"Lamp","basePrice":{"amount":9.5,"currencyCode":"EUR"}}'
        )
        product = obj(update).get("product", {})
        expect("opaque PATCH binds product.product_id", product.get("productId") == "p1", update)
        expect("opaque PATCH merges the body", product.get("name") == "Lamp", update)
        field = await c.post("/v1/productsField", content='{"productId":"p2"}')
        expect("opaque body field", obj(field).get("product", {}).get("productId") == "p2", field)
        same_json(
            "opaque custom verb, body field of a foreign proto2 message",
            await c.post("/v1/notes:echo", content='{"value":"hi"}'),
            '{"note":{"value":"hi"}}',
        )
        missing = await c.post("/v1/notes:echo", content="{}")
        expect("missing proto2 required field -> 400 like Go", missing.status_code == 400, missing)
        search = await c.get("/v1/products/search?query=lamp&min_price.amount=1&min_price.currency_code=EUR")
        expect("opaque server stream", search.status_code == 200 and search.text.startswith('{"result":'), search)
        orders = await c.post("/v1/orders/process", content='{"order":{"orderId":"o1"}}\n{"order":{"orderId":"o2"}}')
        expect("opaque client stream", orders.status_code == 200, orders)
        activity = await c.post("/v1/customer/activity", content='{"customerId":"c1"} {"customerId":"c2"}')
        expect(
            "opaque bidi stream gets one line per message",
            activity.status_code == 200 and len(activity.text.splitlines()) == 2,
            activity,
        )
    elif service == "Greeter":
        for segment, value, field, expected in [
            ("strval", "s", "strVal", "s"),
            ("floatval", "1.5", "floatVal", 1.5),
            ("doubleval", "2.5", "doubleVal", 2.5),
            ("boolval", "true", "boolVal", True),
            ("bytesval", "aGk=", "bytesVal", "aGk="),
            ("bytesval", "aGk", "bytesVal", "aGk="),
            ("int32val", "-3", "int32Val", -3),
            ("uint32val", "3", "uint32Val", 3),
            ("int64val", "-4", "int64Val", "-4"),
            ("uint64val", "4", "uint64Val", "4"),
        ]:
            r = await c.get(f"/say/{segment}/{value}")
            got = json.loads(obj(r).get("message") or "{}") if r.status_code == 200 else {}
            expect(f"helloworld wrapper path variable {field}={value}", got.get(field) == expected, r)
        r = await c.get("/say/int32val/x")
        expect("helloworld invalid wrapper value is 400", r.status_code == 400, r)
    elif service == "Camel_Case_service":
        r = await c.post("/v1/camel_case/books", content='{"title":"t"}')
        expect("camel case body field echoed", obj(r).get("book", {}).get("title") == "t", r)
        state = await c.get("/v1/camel_case/CAMEL_STATUS_PENDING")
        expect("enum path variable by name", obj(state).get("state") == "CAMEL_STATUS_PENDING", state)
        number = await c.get("/v1/camel_case/1")
        expect("enum path variable by number", obj(number).get("state") == "CAMEL_STATUS_AVAILABLE", number)
        unknown = await c.get("/v1/camel_case/NOPE")
        expect("unknown enum name in the path -> 400 like Go", unknown.status_code == 400, unknown)
    elif service == "GenerateUnboundMethodsEchoService":
        msg = '{"id":"x","num":"3","duration":"1.500s"}'
        same_json("unbound method echo", await c.post(f"/{PKG}{service}/Echo", content=msg), msg)
    elif service == "VisibilityRuleEchoService":
        r = await c.post("/v1/example/echo/i1")
        expect("visibility rule path id echoed", obj(r).get("id") == "i1", r)
        q = await c.get("/v1/example/echo_internal?id=q1&internal_field=secret")
        expect("visibility restrictions do not hide fields at runtime", obj(q).get("internalField") == "secret", q)
    elif service == "EnumWithSingleValueService":
        r = await c.post(
            "/v1/example/enum-with-single-value/echo", content='{"value":"ENUM_WITH_SINGLE_VALUE_UNSPECIFIED"}'
        )
        expect("single-value enum accepted", r.status_code == 200, r)
    elif service == "LoginService":
        r = await c.post("/v1/example/login", content='{"username":"u","password":"p"}')
        same_json("login reply prints unpopulated fields", r, '{"message":"","access":false}')


# ------------------------------------------------------------------ main


async def main(descriptor_set: str) -> int:
    with open(descriptor_set, "rb") as f:
        fds = descriptor_pb2.FileDescriptorSet.FromString(f.read())
    pool = descriptor_pool.DescriptorPool()
    services = []
    for file in fds.file:
        pool.Add(file)
        if "examples/internal/" in file.name:
            services.extend(pool.FindFileByName(file.name).services_by_name.values())
    server = grpc.aio.server()
    for s in services:
        server.add_generic_rpc_handlers(
            (grpc.method_handlers_generic_handler(s.full_name, {m.name: handler(m, pool) for m in s.methods}),)
        )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    bindings = checked = 0
    for s in services:
        if s.full_name in COVERED_BY_GO_SUITE:
            continue
        checked += 1
        unbound = s.name == "GenerateUnboundMethodsEchoService"
        # One gateway per service: FooService and Foo2Service bind the same path, as two Go muxes would.
        gateway = Gateway(
            target=f"127.0.0.1:{port}",
            descriptor_sets=[descriptor_set],
            service_filter=s.full_name.__eq__,
            unbound_methods=unbound,
        )
        transport = httpx.ASGITransport(app=gateway)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as client:
            for m in s.methods:
                # Bodies of wrapper types are not objects: WrappersService has value-level checks below.
                if m.input_type.full_name.startswith("google.protobuf."):
                    continue
                for rule in rules(m, unbound):
                    bindings += 1
                    await check_binding(client, m, rule)
            await specific_checks(client, s.name)
        await gateway.aclose()
    await server.stop(None)
    print(f"go examples: {bindings} bindings of {checked} services, {checks} checks, {len(failures)} failures")
    for f in failures:
        print(f"  FAIL {f}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main(sys.argv[1])))
