"""The mapping contract (``contract.toml``) as Python objects, plus the Spark schema each type is parsed with.

ADR-0012: per-type payload versions detected by shape, a known action vocabulary, typed extracted fields.
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from importlib import resources

from pyspark.sql import types as T

SQL_TYPE = {
    "bigint": "BIGINT",
    "int": "INT",
    "boolean": "BOOLEAN",
    "string": "STRING",
    "timestamp": "TIMESTAMP",
    "present": "BOOLEAN",
}
# How each field is read from JSON. Timestamps arrive as strings and are parsed afterwards; a `present` flag
# reads the value as text (objects keep their JSON text), so "not NULL" means the key is there.
_JSON_TYPE = {
    "bigint": T.LongType(),
    "int": T.IntegerType(),
    "boolean": T.BooleanType(),
    "string": T.StringType(),
    "timestamp": T.StringType(),
    "present": T.StringType(),
}


@dataclass(frozen=True)
class Field:
    name: str
    path: str
    type: str


@dataclass(frozen=True)
class Version:
    name: str
    require: tuple[str, ...]
    forbid: tuple[str, ...] = ()


@dataclass(frozen=True)
class Child:
    """A list inside the payload that becomes its own table, one row per element (e.g. push commits)."""

    table: str
    array: str
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class EventType:
    name: str
    table: str
    versions: tuple[Version, ...]
    fields: tuple[Field, ...]
    actions: tuple[str, ...] | None = None  # None: the type has no action vocabulary to check
    children: tuple[Child, ...] = field(default=())

    def payload_schema(self) -> T.StructType:
        """One schema for every version of the type: fields a version lacks simply parse as NULL."""
        tree: dict = {}
        for f in self.fields:
            _insert(tree, f.path.split("."), _JSON_TYPE[f.type])
        for c in self.children:
            _insert(tree, c.array.split("."), T.ArrayType(_struct(_tree_of(c.fields))))
        return _struct(tree)


@dataclass(frozen=True)
class Contract:
    known_event_types: tuple[str, ...]
    types: dict[str, EventType]


def _fields(d: dict) -> tuple[Field, ...]:
    return tuple(Field(name, spec["path"], spec["type"]) for name, spec in d.items())


def _tree_of(fields: tuple[Field, ...]) -> dict:
    tree: dict = {}
    for f in fields:
        _insert(tree, f.path.split("."), _JSON_TYPE[f.type])
    return tree


def _insert(tree: dict, parts: list[str], leaf: T.DataType) -> None:
    head, *rest = parts
    if not rest:
        if isinstance(tree.get(head), dict):
            raise ValueError(f"contract: {head!r} is both a field and an object")
        tree[head] = leaf
        return
    node = tree.setdefault(head, {})
    if not isinstance(node, dict):
        raise ValueError(f"contract: {head!r} is both a field and an object")
    _insert(node, rest, leaf)


def _struct(tree: dict) -> T.StructType:
    return T.StructType([T.StructField(k, _struct(v) if isinstance(v, dict) else v) for k, v in tree.items()])


def parse(text: str) -> Contract:
    raw = tomllib.loads(text)
    types = {}
    for name, t in raw["types"].items():
        types[name] = EventType(
            name=name,
            table=t["table"],
            versions=tuple(Version(v["name"], tuple(v["require"]), tuple(v.get("forbid", ()))) for v in t["versions"]),
            fields=_fields(t["fields"]),
            actions=tuple(t["actions"]) if "actions" in t else None,
            children=tuple(
                Child(cname, c["array"], _fields(c["fields"])) for cname, c in t.get("children", {}).items()
            ),
        )
        for f in types[name].fields + tuple(f for c in types[name].children for f in c.fields):
            if f.type not in SQL_TYPE:
                raise ValueError(f"contract: {name}.{f.name}: unknown type {f.type!r}")
        types[name].payload_schema()  # fails early on contradictory paths
    return Contract(tuple(raw["known_event_types"]), types)


def load() -> Contract:
    return parse(resources.files("gh_events.silver").joinpath("contract.toml").read_text())
