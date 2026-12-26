"""Data-quality checks over a set of tables.

Verifies the guarantees the schema metadata promises — index uniqueness and
foreign-key integrity — plus any custom checks. No database round-trip is
required, and memory stays bounded whatever the table size: each built-in check
is a streaming query run on its own, reading only the key columns.

- Uniqueness counts the distinct keys of one hash bucket of the index at a
  time, one bucket per ``KEYS_PER_PASS`` rows of the table: equal keys hash
  alike, so a duplicate never straddles two buckets.
- A foreign key is an anti-join of its columns against the target's index, so
  only the target's keys are held.

    validate([elections, precincts], checks=[no_future_dates])
"""

from collections.abc import Callable, Iterator

import polars as pl

from .schema import get_foreign_keys, get_index_columns
from .table import Table, tables_by_name

Check = Callable[[dict[str, Table]], "str | None"]

KEYS_PER_PASS = 1 << 22


class ValidationError(Exception):
    pass


def validate(tables: list[Table], checks: list[Check] | tuple[Check, ...] = ()) -> None:
    named = tables_by_name(tables)
    by_entity = {t.entity.__name__: t for t in named.values()}
    errors = [
        error
        for table in named.values()
        for error in (*_index_errors(table), *_fk_errors(table, by_entity))
    ]
    errors += [msg for check in checks if (msg := check(by_entity))]
    if errors:
        raise ValidationError("; ".join(errors))


def _index_errors(table: Table) -> Iterator[str]:
    index = [c.name for c in get_index_columns(table.entity)]
    if not index:
        return
    keys = table.read().select(index)
    key = pl.struct(index)
    buckets = -(-table.n_rows() // KEYS_PER_PASS)
    parts = (
        [keys]
        if buckets <= 1
        else [keys.filter(key.hash() % buckets == b) for b in range(buckets)]
    )
    if dups := sum(_count(part.select(pl.len() - key.n_unique())) for part in parts):
        yield f"{table.name}: index {index} not unique: {dups} duplicate rows"


def _fk_errors(table: Table, by_entity: dict[str, Table]) -> Iterator[str]:
    for fk in get_foreign_keys(table.entity):
        target = by_entity.get(fk.target_entity)
        if target is None:
            continue
        cols, target_cols = list(fk.columns), list(fk.target_columns)
        local = table.read().select(cols)
        if fk.nullable:
            local = local.drop_nulls()
        orphans = (
            local.rename(dict(zip(cols, target_cols)))
            .join(target.read().select(target_cols), on=target_cols, how="anti")
            .select(pl.len())
        )
        if n := _count(orphans):
            yield f"{table.name}.{cols} -> {fk.target_entity}: {n} orphan rows"


def _count(lf: pl.LazyFrame) -> int:
    return int(lf.collect(engine="streaming").item())
