"""``google.api.http`` path templates: parsing, matching and route ordering."""

from __future__ import annotations

import enum
import re
from dataclasses import dataclass
from functools import total_ordering

__all__ = ["PathTemplate"]

_FIELD_PATH = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")
_HEX = "0123456789abcdefABCDEF"


@total_ordering
class _Kind(enum.Enum):
    LITERAL = 0
    ONE = 1  # '*'
    MANY = 2  # '**'

    def __lt__(self, other: _Kind) -> bool:
        return self.value < other.value


@dataclass(frozen=True, slots=True)
class _Segment:
    kind: _Kind
    literal: str | None = None


@dataclass(frozen=True, slots=True)
class _Variable:
    field_path: str
    start: int  # first segment
    end: int  # one past the last segment
    multi_segment: bool


class PathTemplate:
    """A parsed template such as ``/v1/{name=shelves/*/books/*}:archive``."""

    __slots__ = ("_many_index", "_segments", "_template", "_variables", "verb")

    def __init__(self, template: str, segments: list[_Segment], variables: list[_Variable], verb: str | None):
        self._template = template
        self._segments = tuple(segments)
        self._variables = tuple(variables)
        self.verb = verb
        many = [i for i, s in enumerate(segments) if s.kind is _Kind.MANY]
        if len(many) > 1:
            raise ValueError(f"only one '**' allowed in template: {template}")
        self._many_index = many[0] if many else -1

    @classmethod
    def parse(cls, template: str) -> PathTemplate:
        if not template.startswith("/"):
            raise ValueError(f"template must start with '/': {template}")
        body = template[1:]
        verb = None
        # After a closing variable the verb is everything past the first ':' (it may contain ':',
        # as in "{id}:custom:custom"); after a literal segment, everything past the last ':'.
        last_brace, last_slash = body.rfind("}"), body.rfind("/")
        if last_brace > last_slash:
            colon = last_brace + 1 if body.startswith(":", last_brace + 1) else -1
        else:
            colon = body.rfind(":") if body.rfind(":") > last_slash else -1
        if colon >= 0:
            verb, body = body[colon + 1 :], body[:colon]
            if not verb:
                raise ValueError(f"empty verb in template: {template}")

        segments: list[_Segment] = []
        variables: list[_Variable] = []
        i = 0
        while True:
            if i < len(body) and body[i] == "{":
                close = body.find("}", i)
                if close < 0:
                    raise ValueError(f"unclosed '{{' in template: {template}")
                inner = body[i + 1 : close]
                field_path, _, sub = inner.partition("=")
                sub = sub or "*"
                if not _FIELD_PATH.fullmatch(field_path):
                    raise ValueError(f"invalid field path {field_path!r} in: {template}")
                if "{" in sub:
                    raise ValueError(f"invalid variable {inner!r} in: {template}")
                start = len(segments)
                segments.extend(_segment(s, template) for s in sub.split("/"))
                multi = len(segments) - start > 1 or segments[start].kind is _Kind.MANY
                variables.append(_Variable(field_path, start, len(segments), multi))
                i = close + 1
            else:
                slash = body.find("/", i)
                end = len(body) if slash < 0 else slash
                segments.append(_segment(body[i:end], template))
                i = end
            if i >= len(body):
                break
            if body[i] != "/":
                raise ValueError(f"expected '/' at position {i + 1} in: {template}")
            i += 1
        return cls(template, segments, variables, verb)

    @property
    def field_paths(self) -> list[str]:
        """Field paths bound by this template, in order."""
        return [v.field_path for v in self._variables]

    def specificity_key(self) -> tuple:
        """Sort key, most specific first: a verb, then literal < ``*`` < ``**`` per segment, then longer."""
        return (self.verb is None, (*tuple(s.kind.value for s in self._segments), 3), -len(self._segments))

    def match(self, raw_path: str) -> dict[str, str] | None:
        """Matches a raw (percent-encoded) path; returns captured variables or ``None``.

        Raises ``ValueError`` on malformed percent-encoding.
        """
        if not raw_path.startswith("/"):
            return None
        path = raw_path[1:]
        if self.verb is not None:
            suffix = ":" + self.verb
            if not path.endswith(suffix):
                return None
            path = path[: -len(suffix)]
        if path.endswith("/"):
            path = path[:-1]
        parts = path.split("/")
        bounds = self._bounds(len(parts))
        if bounds is None:
            return None
        for s, seg in enumerate(self._segments):
            if seg.kind is _Kind.LITERAL and seg.literal != decode(parts[bounds[s]], keep_slash=False):
                return None
            if seg.kind is _Kind.ONE and not parts[bounds[s]]:
                return None
        return {
            v.field_path: decode("/".join(parts[bounds[v.start] : bounds[v.end]]), keep_slash=v.multi_segment)
            for v in self._variables
        }

    def _bounds(self, part_count: int) -> list[int] | None:
        """``bounds[i]`` is the first path part consumed by segment ``i``; only ``**`` takes 0..n parts."""
        fixed = len(self._segments) - (self._many_index >= 0)
        if part_count != fixed if self._many_index < 0 else part_count < fixed:
            return None
        bounds, pos = [], 0
        for s in range(len(self._segments)):
            bounds.append(pos)
            pos += part_count - fixed if s == self._many_index else 1
        bounds.append(pos)
        return bounds

    def __str__(self) -> str:
        return self._template

    def __repr__(self) -> str:
        return f"PathTemplate({self._template!r})"


def _segment(s: str, template: str) -> _Segment:
    if s == "*":
        return _Segment(_Kind.ONE)
    if s == "**":
        return _Segment(_Kind.MANY)
    if not s or any(c in s for c in "{}=*"):
        raise ValueError(f"invalid segment {s!r} in: {template}")
    return _Segment(_Kind.LITERAL, s)


def decode(s: str, *, keep_slash: bool) -> str:
    """Percent-decodes ``s`` as UTF-8; with ``keep_slash``, ``%2F`` stays encoded (multi-segment variables)."""
    if "%" not in s:
        return s
    out = bytearray()
    i = 0
    while i < len(s):
        c = s[i]
        if c != "%":
            out += c.encode()
            i += 1
            continue
        if i + 2 >= len(s) or s[i + 1] not in _HEX or s[i + 2] not in _HEX:
            raise ValueError(f"malformed percent-encoding in path: {s}")
        b = int(s[i + 1 : i + 3], 16)
        out += s[i : i + 3].encode() if keep_slash and b == 0x2F else bytes([b])
        i += 3
    return out.decode("utf-8", errors="replace")
