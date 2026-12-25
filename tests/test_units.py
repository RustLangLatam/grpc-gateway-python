"""Pieces without a server: path templates, route validation, header mapping, service configs."""

from __future__ import annotations

import grpc
import pytest
from conftest import DESCRIPTOR_SET
from google.api import http_pb2

from grpc_gateway import Gateway, GatewayError, PathTemplate, load_http_rules
from grpc_gateway.headers import parse_timeout, to_http_headers, to_metadata


class TestPathTemplate:
    @pytest.mark.parametrize(
        ("template", "path", "expected"),
        [
            ("/v1/{name=shelves/*}", "/v1/shelves/1", {"name": "shelves/1"}),
            ("/v1/{path=**}", "/v1/a/b%2Fc", {"path": "a/b%2Fc"}),
            ("/v1/{id}:custom:verb", "/v1/7:custom:verb", {"id": "7"}),
            ("/v1/a:b", "/v1/a:b", {}),
            ("/v1/{id}", "/v1/x/", {"id": "x"}),
            ("/v1/{id}", "/v1/caf%C3%A9", {"id": "café"}),
        ],
    )
    def test_matches(self, template, path, expected):
        assert PathTemplate.parse(template).match(path) == expected

    @pytest.mark.parametrize(
        ("template", "path"),
        [("/v1/{id}", "/v2/x"), ("/v1/{id}", "/v1/"), ("/v1/{id}:verb", "/v1/x"), ("/v1/{id}", "v1/x")],
    )
    def test_rejects(self, template, path):
        assert PathTemplate.parse(template).match(path) is None

    @pytest.mark.parametrize(
        "template", ["v1", "/v1/{id", "/v1/{1x}", "/v1/{a}:", "/v1/**/**", "/v1/a*", "/v1/{a}b", "/v1/{a={b}}"]
    )
    def test_invalid_templates(self, template):
        with pytest.raises(ValueError):
            PathTemplate.parse(template)

    def test_malformed_percent_encoding(self):
        with pytest.raises(ValueError):
            PathTemplate.parse("/v1/{id}").match("/v1/%4")

    def test_specificity(self):
        templates = [PathTemplate.parse(t) for t in ("/v1/{a=**}", "/v1/{a}", "/v1/x", "/v1/{a}:verb")]
        ordered = sorted(templates, key=PathTemplate.specificity_key)
        assert [str(t) for t in ordered] == ["/v1/{a}:verb", "/v1/x", "/v1/{a}", "/v1/{a=**}"]
        assert repr(templates[1]) == "PathTemplate('/v1/{a}')"


def _rules(**rule) -> http_pb2.Http:
    return http_pb2.Http(rules=[http_pb2.HttpRule(selector="example.v1.LibraryService.Echo", **rule)])


def _gateway(**options) -> Gateway:
    return Gateway(target="localhost:1", descriptor_sets=[DESCRIPTOR_SET], **options)


class TestRouteValidation:
    def test_needs_exactly_one_upstream(self):
        with pytest.raises(ValueError, match="exactly one"):
            Gateway(descriptor_sets=[DESCRIPTOR_SET])

    @pytest.mark.parametrize(
        ("rule", "message"),
        [
            ({"get": "/x/{missing}"}, "not found"),
            ({"get": "/x/{labels}"}, "scalar"),
            ({"get": "/x/{nested}"}, "scalar"),
            ({"post": "/x", "body": "nope"}, "body field"),
            ({"get": "/x", "response_body": "nope"}, "response_body"),
            ({"get": "x"}, "invalid http rule"),
            ({}, "without pattern"),
        ],
    )
    def test_invalid_rules_fail_at_startup(self, rule, message):
        with pytest.raises(ValueError, match=message):
            _gateway(http_rules=_rules(**rule))

    def test_rule_without_selector(self):
        with pytest.raises(ValueError, match="selector"):
            _gateway(http_rules=http_pb2.Http(rules=[http_pb2.HttpRule(get="/x")]))

    def test_duplicate_binding(self):
        rules = http_pb2.Http(
            rules=[http_pb2.HttpRule(selector="example.v1.LibraryService.Unannotated", get="/v1/echo/{id}")]
        )
        with pytest.raises(ValueError, match="duplicate binding"):
            _gateway(http_rules=rules)

    def test_custom_pattern_and_external_rules(self):
        rule = http_pb2.HttpRule(custom=http_pb2.CustomHttpPattern(kind="SEARCH", path="/v1/find"))
        gw = _gateway(http_rules=_rules(custom=rule.custom))
        assert "SEARCH /v1/find" in gw.bindings

    def test_service_filter(self):
        assert _gateway(service_filter=lambda name: False).bindings == []

    def test_load_http_rules_yaml_and_json(self, tmp_path):
        yaml_file = tmp_path / "api.yaml"
        yaml_file.write_text("http:\n  rules:\n    - selector: a.B.C\n      get: /v1/c\n")
        json_file = tmp_path / "api.json"
        json_file.write_text('{"http": {"rules": [{"selector": "a.B.C", "post": "/v1/c", "body": "*"}]}}')
        assert load_http_rules(yaml_file).rules[0].get == "/v1/c"
        assert load_http_rules(json_file).rules[0].body == "*"


class TestHeaders:
    def test_binary_metadata_round_trip(self):
        md = to_metadata([("grpc-metadata-trace-bin", "aGk="), ("grpc-metadata-url-bin", "aGk-")], None)
        assert md == [("trace-bin", b"hi"), ("url-bin", b"hi>")]
        assert to_http_headers([("trace-bin", b"hi"), ("k", "a"), ("k", "b")], "P-") == [
            ("P-trace-bin", "aGk="),
            ("P-k", "a, b"),
        ]

    def test_invalid_binary_metadata(self):
        with pytest.raises(GatewayError):
            to_metadata([("grpc-metadata-x-bin", "@@@")], None)

    def test_drops_forbidden_and_non_ascii(self):
        md = to_metadata(
            [("grpc-metadata-connection", "x"), ("grpc-metadata-k", "ñ"), ("grpc-metadata-K Y", "v")], None
        )
        assert md == []

    @pytest.mark.parametrize(("value", "seconds"), [("1H", 3600), ("2M", 120), ("3S", 3), ("5m", 0.005), ("7u", 7e-6)])
    def test_timeouts(self, value, seconds):
        assert parse_timeout(value) == pytest.approx(seconds)

    def test_invalid_timeout(self):
        with pytest.raises(GatewayError) as e:
            parse_timeout("123456789S")
        assert e.value.code == grpc.StatusCode.INVALID_ARGUMENT


class TestObjectFramer:
    def test_splits_objects_across_any_chunking(self):
        from grpc_gateway.gateway import _ObjectFramer

        body = '{"a": "x}{\\"y"} \n{"b": [1, {"c": "\\\\"}]}{"d":{}}'
        for size in (1, 2, 3, 7, len(body)):
            framer, out = _ObjectFramer(), []
            for i in range(0, len(body), size):
                out += framer.feed(body[i : i + size])
            framer.close()
            assert out == ['{"a": "x}{\\"y"}', '{"b": [1, {"c": "\\\\"}]}', '{"d":{}}'], size

    @pytest.mark.parametrize("body", ["[1]", '{"a":1} 2', "{" * 101, '{"a":1'])
    def test_rejects(self, body):
        from grpc_gateway.gateway import _ObjectFramer

        framer = _ObjectFramer()
        with pytest.raises(ValueError):
            framer.feed(body)
            framer.close()


class TestForwardedHeaders:
    def test_bad_client_values_do_not_hide_the_peer(self):
        md = dict(to_metadata([("x-forwarded-for", "café"), ("x-forwarded-host", "b\x01"), ("host", "h")], "10.0.0.1"))
        assert md["x-forwarded-for"] == "10.0.0.1"
        assert md["x-forwarded-host"] == "h"


def test_unknown_load_balancing_policy_fails_at_startup():
    with pytest.raises(ValueError, match="round_robin"):
        _gateway(load_balancing_policy="round_robbin")
    assert _gateway(load_balancing_policy="round_robin").bindings
