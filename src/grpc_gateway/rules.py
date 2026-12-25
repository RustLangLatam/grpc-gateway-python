"""External ``google.api.Http`` rules, as in a gRPC service config file."""

from __future__ import annotations

import json
import os

from google.api import http_pb2
from google.protobuf import json_format

__all__ = ["load_http_rules"]


def load_http_rules(path: str | os.PathLike) -> http_pb2.Http:
    """Reads the ``http`` section of a service config (``.yaml`` needs PyYAML, or ``.json``)."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    if str(path).endswith((".yaml", ".yml")):
        try:
            import yaml
        except ImportError:
            raise ImportError("YAML service configs need PyYAML: pip install 'grpc-gateway-python[yaml]'") from None
        config = yaml.safe_load(text) or {}
    else:
        config = json.loads(text)
    return json_format.ParseDict(config.get("http", {}), http_pb2.Http(), ignore_unknown_fields=True)
