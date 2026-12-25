"""Routes: one ``google.api.http`` binding of one gRPC method."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field

from google.api import annotations_pb2, http_pb2
from google.protobuf.descriptor import Descriptor, FieldDescriptor, MethodDescriptor, ServiceDescriptor

from .path_template import PathTemplate

__all__ = ["Route", "build_routes"]

HTTP_BODY = "google.api.HttpBody"
FIELD_MASK = "google.protobuf.FieldMask"
_PATTERNS = ("get", "put", "post", "delete", "patch")


def is_message(f: FieldDescriptor) -> bool:
    return f.type in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP)


def is_map(f: FieldDescriptor) -> bool:
    return is_message(f) and f.is_repeated and f.message_type.GetOptions().map_entry


def is_well_known(d: Descriptor) -> bool:
    """Well-known types with a scalar JSON form, accepted as one path or query value."""
    n = d.full_name
    return n.startswith("google.protobuf.") and n not in ("google.protobuf.Any", "google.protobuf.Struct")


def resolve(type_: Descriptor, dotted: str, *, allow_json_name: bool) -> list[FieldDescriptor] | None:
    """Field chain for a dotted path, or ``None`` when a name is unknown.

    Raises ``ValueError`` when an intermediate field is not a singular message.
    """
    chain: list[FieldDescriptor] = []
    current: Descriptor | None = type_
    names = dotted.split(".")
    for i, name in enumerate(names):
        if current is None:
            raise ValueError(f"invalid path: {names[i - 1]!r} is not a message")
        f = current.fields_by_name.get(name)
        if f is None and allow_json_name:
            f = next((x for x in current.fields if x.json_name == name), None)
        if f is None:
            return None
        chain.append(f)
        singular_message = is_message(f) and not f.is_repeated
        current = f.message_type if singular_message and not is_well_known(f.message_type) else None
    return chain


@dataclass(frozen=True, slots=True)
class Route:
    http_method: str
    template: PathTemplate
    body: str  # "", "*" or a top-level field name
    body_field: FieldDescriptor | None
    response_field: FieldDescriptor | None
    path_fields: dict[str, list[FieldDescriptor]] = field(hash=False)
    method: MethodDescriptor = field(hash=False)

    @property
    def grpc_path(self) -> str:
        return f"/{self.method.containing_service.full_name}/{self.method.name}"

    def bound_field_paths(self) -> list[list[str]]:
        """Field paths set by the path or body; query parameters sharing a prefix with them are ignored."""
        out = [[f.name for f in chain] for chain in self.path_fields.values()]
        if self.body_field is not None:
            out.append([self.body_field.name])
        return out

    @classmethod
    def create(cls, http_method: str, pattern: str, body: str, response_body: str, method: MethodDescriptor) -> Route:
        where = f"{method.full_name} ({http_method} {pattern})"
        try:
            template = PathTemplate.parse(pattern)
        except ValueError as e:
            raise ValueError(f"invalid http rule for {where}: {e}") from None
        in_type = method.input_type
        path_fields: dict[str, list[FieldDescriptor]] = {}
        for fp in template.field_paths:
            chain = resolve(in_type, fp, allow_json_name=False)
            if chain is None:
                raise ValueError(f"path variable {fp!r} not found in {in_type.full_name} for {where}")
            leaf = chain[-1]
            if is_map(leaf) or (is_message(leaf) and not is_well_known(leaf.message_type)):
                raise ValueError(f"path variable {fp!r} must be a scalar or repeated scalar in {where}")
            path_fields[fp] = chain
        body_field = None
        if body and body != "*":
            body_field = in_type.fields_by_name.get(body)
            if body_field is None:
                raise ValueError(f"body field {body!r} not found in {in_type.full_name} for {where}")
        response_field = None
        if response_body:
            response_field = method.output_type.fields_by_name.get(response_body)
            if response_field is None:
                raise ValueError(f"response_body field {response_body!r} not found for {where}")
        if method.client_streaming and path_fields:
            # The request body is the message stream: there is no single message to bind variables to.
            raise ValueError(f"client streaming method cannot bind path variables: {where}")
        return cls(http_method.upper(), template, body, body_field, response_field, path_fields, method)


def http_rule(method: MethodDescriptor) -> http_pb2.HttpRule | None:
    opts = method.GetOptions()
    return opts.Extensions[annotations_pb2.http] if opts.HasExtension(annotations_pb2.http) else None


def _from_rule(rule: http_pb2.HttpRule, method: MethodDescriptor) -> Route:
    kind = rule.WhichOneof("pattern")
    if kind in _PATTERNS:
        verb, path = kind.upper(), getattr(rule, kind)
    elif kind == "custom":
        verb, path = rule.custom.kind, rule.custom.path
    else:
        raise ValueError(f"http rule without pattern: {method.full_name}")
    return Route.create(verb, path, rule.body, rule.response_body, method)


def routes_for(method: MethodDescriptor, external: Iterable[http_pb2.HttpRule], unbound: bool) -> list[Route]:
    rules = list(external)
    annotation = http_rule(method)
    if annotation is not None:
        rules.append(annotation)
    out = []
    for rule in rules:
        out.append(_from_rule(rule, method))
        for extra in rule.additional_bindings:
            if extra.additional_bindings:
                raise ValueError(f"nested additional_bindings are not allowed: {method.full_name}")
            out.append(_from_rule(extra, method))
    if not rules and unbound:
        out.append(Route.create("POST", f"/{method.containing_service.full_name}/{method.name}", "*", "", method))
    return out


def build_routes(
    services: Iterable[ServiceDescriptor], rules: http_pb2.Http | None = None, *, unbound_methods: bool = False
) -> list[Route]:
    """Routes for every method of ``services``, most specific template first.

    ``rules`` adds bindings from a service config (``http.rules``) to those in the annotations.
    """
    external: dict[str, list[http_pb2.HttpRule]] = {}
    for rule in rules.rules if rules is not None else ():
        if not rule.selector:
            raise ValueError(f"http rule without selector: {rule}")
        external.setdefault(rule.selector, []).append(rule)
    seen: dict[tuple[str, str], Route] = {}
    for service in services:
        for method in service.methods:
            for route in routes_for(method, external.get(method.full_name, ()), unbound_methods):
                key = (route.http_method, str(route.template))
                previous = seen.setdefault(key, route)
                if previous.method.full_name != method.full_name:
                    raise ValueError(
                        f"duplicate binding {key[0]} {key[1]} for {previous.method.full_name} and {method.full_name}"
                    )
    return sorted(seen.values(), key=lambda r: r.template.specificity_key())
