"""Entity schema definitions using plain classes + type hints::

    class Election(Entity):
        eid: Annotated[str, Index]
        start_date: datetime
        is_individual: bool

    class ElectionPrecinct(Entity):
        pid: Annotated[str, Index]
        name: str
        eligible_voters: float | None
        geo_parent: GeographicalUnit
        election: Election
        kind: Literal["urban", "rural"]

A ``Literal`` of strings is a categorical column, stored as ``pl.Enum`` so a
write outside its values fails. An entity-typed field is a foreign key: it flattens to the target's index
columns, prefixed with the field name. Only index fields are expanded when
resolving a target, so self-references and other FK cycles through non-index
fields terminate.

A field can also be declared by value, as a ``Col``; on the class it is then
its column name, so queries name columns through the entity::

    class Shot(Entity):
        match = Col(Annotated[Match, Index])   # same field as `match: Annotated[Match, Index]`
        x = Col(float)

    pl.col(Shot.x)       # "x"
    Shot.match           # "match__match_id"

A class declares its fields either way, not both; a subclass may use the other.
"""

import inspect
import sys
import types
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from functools import cache
from typing import (
    Annotated,
    Literal,
    Self,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)


class Index:
    """Marker for index (primary key) fields. Use via ``Annotated[str, Index]``."""


class Entity:
    """Base class for datazimmer entity schemas.

    Subclass and annotate fields (or declare them as ``Col``) to define a schema.
    Entity classes are never instantiated — they are pure schema descriptors.
    """


class Col:
    """An entity field declared by value: ``x = Col(float)`` is the field ``x: float``.

    Read on its class, the field is its column (a ``ColumnName``): a foreign key's
    flattened column, or for a key to a composite index only its prefix, whose
    attributes name the key's columns. A string hint is a forward reference,
    evaluated in the class's module like a string annotation.
    """

    def __init__(self, hint: object) -> None:
        self.hint = hint
        self.name = ""

    def __set_name__(self, owner: type, name: str) -> None:
        self.name = name

    def __get__(self, obj: object, owner: "type[Entity]") -> "ColumnName":
        return _column_name(owner, self.name)


class ColumnName(str):
    """A flat column name. On a foreign key, ``.<field>`` names the column of one
    index field of the target (``Recount.candidacy.election`` is
    ``candidacy__election__eid``), so a key to a composite index, whose own name
    is only the prefix of its columns, still names each of them."""

    _path: str
    _target: "type[Entity] | None"

    def __new__(
        cls, name: str, path: str = "", target: "type[Entity] | None" = None
    ) -> Self:
        column = super().__new__(cls, name)
        column._path, column._target = path or name, target
        return column

    def __getattr__(self, field: str) -> "ColumnName":
        if (
            field.startswith("_")
            or self._target is None
            or field not in _index_fields(self._target)
        ):
            raise AttributeError(f"{self!r} has no key field {field!r}")
        sub = _column_name(self._target, field)
        prefix = f"{self._path}{PREFIX_SEP}"
        return ColumnName(f"{prefix}{sub}", f"{prefix}{sub._path}", sub._target)


class SchemaError(Exception):
    pass


PREFIX_SEP = "__"
_PRIMITIVE_TYPES = frozenset({int, float, str, bool, bytes, datetime})
_JSON_TYPES: dict[str, dict] = {
    "int": {"type": "integer"},
    "float": {"type": "number"},
    "str": {"type": "string"},
    "bool": {"type": "boolean"},
    "bytes": {"type": "string", "contentEncoding": "base64"},
    "datetime": {"type": "string", "format": "date-time"},
}


@dataclass(frozen=True, slots=True)
class ColumnInfo:
    """A flat table column derived from an entity schema."""

    name: str
    dtype: type
    nullable: bool = False
    is_index: bool = False
    fk_entity: type | None = None
    categories: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class ForeignKey:
    """A foreign-key relation: local columns referencing a target entity's index."""

    columns: tuple[str, ...]
    target_entity: str
    target_columns: tuple[str, ...]
    nullable: bool = False


def _unwrap_optional(hint) -> tuple[type, bool]:
    origin = get_origin(hint)
    if origin is Union or origin is types.UnionType:
        args = get_args(hint)
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return non_none[0], True
    return hint, False


def _unwrap_annotated(hint) -> tuple[type, tuple]:
    if get_origin(hint) is Annotated:
        args = get_args(hint)
        return args[0], args[1:]
    return hint, ()


def _resolve_hint(hint) -> tuple[type, bool, bool]:
    """Returns (base_type, nullable, is_index)."""
    hint, nullable = _unwrap_optional(hint)
    base, markers = _unwrap_annotated(hint)
    # Handle Annotated[Optional[X], ...] edge case
    inner, inner_nullable = _unwrap_optional(base)
    if inner_nullable:
        base, nullable = inner, True
    is_index = Index in markers or any(isinstance(m, Index) for m in markers)
    return base, nullable, is_index


def _str_literal(t) -> tuple[str, ...] | None:
    """The values of a ``Literal`` of strings, else ``None``."""
    if get_origin(t) is not Literal:
        return None
    values = get_args(t)
    return values if all(isinstance(v, str) for v in values) else None


def _is_entity(t) -> bool:
    return isinstance(t, type) and issubclass(t, Entity) and t is not Entity


def _hints(entity_cls: type[Entity]) -> dict[str, object]:
    """Each field's hint, a base class's fields first, each class's in order."""
    annotated = get_type_hints(entity_cls, include_extras=True)
    hints: dict[str, object] = {}
    for klass in reversed(entity_cls.__mro__):
        names = [n for n in inspect.get_annotations(klass) if not n.startswith("_")]
        cols = {n: v.hint for n, v in vars(klass).items() if isinstance(v, Col)}
        if names and cols:
            raise SchemaError(
                f"{klass.__name__}: fields are annotations or Col, not both"
            )
        hints |= {n: annotated[n] for n in names}
        hints |= {n: _evaluate(klass, h) for n, h in cols.items()}
    return hints


def _evaluate(klass: type, hint: object) -> object:
    if not isinstance(hint, str):
        return hint
    return eval(hint, vars(sys.modules[klass.__module__]), dict(vars(klass)))


def _fields(entity_cls: type[Entity]) -> list[tuple[str, type, bool, bool]]:
    """``(name, base_type, nullable, is_index)`` for each public field."""
    fields = []
    for name, hint in _hints(entity_cls).items():
        if name.startswith("_"):
            continue
        base, nullable, is_index = _resolve_hint(hint)
        if not (_is_entity(base) or base in _PRIMITIVE_TYPES or _str_literal(base)):
            raise SchemaError(f"{entity_cls.__name__}.{name}: unsupported type {hint}")
        fields.append((name, base, nullable, is_index))
    return fields


def _index_fields(entity_cls: type[Entity]) -> list[str]:
    return [name for name, _, _, is_index in _fields(entity_cls) if is_index]


@cache
def _column_name(entity_cls: type[Entity], field: str) -> ColumnName:
    base = next((b for name, b, _, _ in _fields(entity_cls) if name == field), None)
    if base is None:
        raise SchemaError(f"{entity_cls.__name__} has no field {field!r}")
    if not _is_entity(base):
        return ColumnName(field)
    index = _target_index(entity_cls, field, base)
    flat = f"{field}{PREFIX_SEP}{index[0].name}" if len(index) == 1 else field
    return ColumnName(flat, field, base)


def _target_index(
    entity_cls: type[Entity], name: str, target: type
) -> list[ColumnInfo]:
    index = get_index_columns(target)
    if not index:
        raise SchemaError(
            f"{entity_cls.__name__}.{name}: {target.__name__} has no Index to reference"
        )
    return index


def _columns(entity_cls: type[Entity], index_only: bool) -> list[ColumnInfo]:
    columns: list[ColumnInfo] = []
    for name, base, nullable, is_index in _fields(entity_cls):
        if index_only and not is_index:
            continue
        if _is_entity(base):
            columns += [
                replace(
                    c,
                    name=f"{name}{PREFIX_SEP}{c.name}",
                    nullable=nullable,
                    is_index=is_index,
                    fk_entity=base,
                )
                for c in _target_index(entity_cls, name, base)
            ]
        elif categories := _str_literal(base):
            columns.append(ColumnInfo(name, str, nullable, is_index, None, categories))
        else:
            columns.append(ColumnInfo(name, base, nullable, is_index))
    return columns


def get_columns(entity_cls: type[Entity]) -> list[ColumnInfo]:
    """Get flat column list for an entity, expanding FK references."""
    return _columns(entity_cls, index_only=False)


def get_index_columns(entity_cls: type[Entity]) -> list[ColumnInfo]:
    return _columns(entity_cls, index_only=True)


def get_property_columns(entity_cls: type[Entity]) -> list[ColumnInfo]:
    return [c for c in get_columns(entity_cls) if not c.is_index]


def get_foreign_keys(entity_cls: type[Entity]) -> list[ForeignKey]:
    """Foreign-key relations declared by entity-typed fields."""
    fks: list[ForeignKey] = []
    for name, base, nullable, _ in _fields(entity_cls):
        if not _is_entity(base):
            continue
        target = tuple(c.name for c in _target_index(entity_cls, name, base))
        fks.append(
            ForeignKey(
                columns=tuple(f"{name}{PREFIX_SEP}{c}" for c in target),
                target_entity=base.__name__,
                target_columns=target,
                nullable=nullable,
            )
        )
    return fks


def entity_metadata(entity_cls: type[Entity]) -> dict:
    """Full schema descriptor for an entity.

    Carries the column list, the index (uniqueness key), the sort order, and
    foreign keys — everything needed to materialize a SQL schema, render an ER
    diagram, or regenerate the entity from a published manifest.
    """
    columns = get_columns(entity_cls)
    index = [c.name for c in columns if c.is_index]
    return {
        "name": entity_cls.__name__,
        "doc": entity_cls.__doc__ or "",
        "columns": [
            {
                "name": c.name,
                "dtype": c.dtype.__name__,
                "nullable": c.nullable,
                "is_index": c.is_index,
                "fk_entity": c.fk_entity.__name__ if c.fk_entity else None,
                "categories": list(c.categories) if c.categories else None,
            }
            for c in columns
        ],
        "index": index,
        "sorted_by": index,
        "foreign_keys": [asdict(fk) for fk in get_foreign_keys(entity_cls)],
    }


def get_polars_schema(entity_cls: type[Entity]) -> dict:
    """Return ``{column_name: polars_dtype}`` mapping."""
    import polars as pl

    type_map: dict[type, pl.DataType] = {
        int: pl.Int64(),
        float: pl.Float64(),
        str: pl.String(),
        bool: pl.Boolean(),
        bytes: pl.Binary(),
        datetime: pl.Datetime(),
    }
    return {
        c.name: pl.Enum(c.categories) if c.categories else type_map[c.dtype]
        for c in get_columns(entity_cls)
    }


def to_json_schema(entity_cls: type[Entity]) -> dict:
    """Export entity definition as JSON Schema."""
    meta = entity_metadata(entity_cls)
    properties: dict[str, dict] = {}
    for col in meta["columns"]:
        prop = dict(_JSON_TYPES[col["dtype"]])
        if col["categories"]:
            prop["enum"] = col["categories"]
        if col["nullable"]:
            prop = {"anyOf": [prop, {"type": "null"}]}
        if col["fk_entity"]:
            prop["$comment"] = f"FK -> {col['fk_entity']}"
        properties[col["name"]] = prop

    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": meta["name"],
        "description": meta["doc"],
        "type": "object",
        "properties": properties,
        "required": [c["name"] for c in meta["columns"] if not c["nullable"]],
        "x-index": meta["index"],
        "x-unique": meta["index"],
        "x-sorted-by": meta["sorted_by"],
        "x-foreign-keys": meta["foreign_keys"],
    }
