"""Compiles the example protos: Python stubs and a descriptor set, into ``examples/gen`` by default."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import grpc_tools
from grpc_tools import protoc

HERE = Path(__file__).resolve().parent
PROTOS = HERE / "protos"


def _include_dirs() -> list[str]:
    from google.api import annotations_pb2  # googleapis-common-protos ships the .proto files too

    googleapis = Path(annotations_pb2.__file__).resolve().parent.parent.parent
    well_known = Path(grpc_tools.__file__).resolve().parent / "_proto"
    return [str(PROTOS), str(googleapis), str(well_known)]


def generate(out: str | os.PathLike = HERE / "gen") -> Path:
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    sources = [str(p.relative_to(PROTOS)) for p in PROTOS.rglob("*.proto")]
    args = ["protoc", *(f"-I{d}" for d in _include_dirs())]
    args += [f"--python_out={out}", f"--grpc_python_out={out}", f"--pyi_out={out}"]
    args += ["--include_imports", f"--descriptor_set_out={out / 'library.pb'}", *sources]
    if protoc.main(args) != 0:
        raise RuntimeError("protoc failed")
    return out


if __name__ == "__main__":
    print(generate(sys.argv[1] if len(sys.argv) > 1 else HERE / "gen"))
