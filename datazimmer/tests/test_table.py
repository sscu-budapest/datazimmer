from datetime import datetime
from pathlib import Path
from typing import Annotated, Literal

import polars as pl
import pytest
from shackleton import UnknownKeyError

from datazimmer.schema import Entity, Index
from datazimmer.table import SchemaError, Table


class Election(Entity):
    eid: Annotated[str, Index]
    start_date: datetime
    is_individual: bool


class GeographicalUnit(Entity):
    gid: Annotated[str, Index]
    name: str | None


class ElectionPrecinct(Entity):
    pid: Annotated[str, Index]
    name: str
    geo_parent: GeographicalUnit
    election: Election


class Ballot(Entity):
    bid: Annotated[int, Index]
    kind: Literal["postal", "booth"]
    note: str | None


SAMPLE_ELECTIONS = pl.DataFrame(
    {
        "eid": ["e1", "e2", "e3"],
        "start_date": [
            datetime(2022, 1, 1),
            datetime(2022, 4, 3),
            datetime(2022, 10, 1),
        ],
        "is_individual": [True, False, True],
    }
)


@pytest.fixture
def election_table(tmp_path: Path) -> Table:
    return Table(Election, tmp_path / "elections")


@pytest.fixture
def precinct_table(tmp_path: Path) -> Table:
    return Table(ElectionPrecinct, tmp_path / "precincts")


def test_write_and_read(election_table: Table):
    election_table.write(SAMPLE_ELECTIONS)
    result = election_table.collect()
    assert result.shape == (3, 3)
    assert set(result.columns) == {"eid", "start_date", "is_individual"}


def test_append(election_table: Table):
    election_table.write(SAMPLE_ELECTIONS)
    extra = pl.DataFrame(
        {
            "eid": ["e4"],
            "start_date": [datetime(2023, 1, 1)],
            "is_individual": [False],
        }
    )
    election_table.append(extra)
    assert election_table.collect().shape[0] == 4


def test_replace(election_table: Table):
    election_table.write(SAMPLE_ELECTIONS)
    updated = pl.DataFrame(
        {
            "eid": ["e1"],
            "start_date": [datetime(2025, 1, 1)],
            "is_individual": [False],
        }
    )
    election_table.replace(updated)
    result = election_table.collect()
    assert result.shape[0] == 3
    row = result.filter(pl.col("eid") == "e1")
    assert row["is_individual"][0] is False


def test_purge(election_table: Table):
    election_table.write(SAMPLE_ELECTIONS)
    election_table.purge()
    assert election_table.collect().shape[0] == 0


def test_read_lazy(election_table: Table):
    election_table.write(SAMPLE_ELECTIONS)
    lf = election_table.read()
    assert isinstance(lf, pl.LazyFrame)
    assert lf.collect().shape == (3, 3)


def test_missing_columns(election_table: Table):
    bad = pl.DataFrame({"eid": ["e1"], "start_date": [datetime(2022, 1, 1)]})
    with pytest.raises(SchemaError, match="missing columns"):
        election_table.write(bad)


def test_extra_columns(election_table: Table):
    bad = SAMPLE_ELECTIONS.with_columns(pl.lit("x").alias("bonus"))
    with pytest.raises(SchemaError, match="unexpected columns"):
        election_table.write(bad)


def test_type_coercion(election_table: Table):
    df = pl.DataFrame(
        {
            "eid": ["e1"],
            "start_date": [datetime(2022, 1, 1)],
            "is_individual": [1],  # int, should coerce to bool
        }
    )
    election_table.write(df)
    result = election_table.collect()
    assert result.schema["is_individual"] == pl.Boolean


def test_fk_expanded_columns(precinct_table: Table):
    df = pl.DataFrame(
        {
            "pid": ["p1"],
            "name": ["District 5"],
            "geo_parent__gid": ["g1"],
            "election__eid": ["e1"],
        }
    )
    precinct_table.write(df)
    result = precinct_table.collect()
    assert "geo_parent__gid" in result.columns
    assert "election__eid" in result.columns


def test_record_writer_writes_records_in_the_table_dtypes(election_table: Table):
    with election_table.get_record_writer() as w:
        w.add_to_batch(
            {"eid": "e1", "start_date": datetime(2022, 1, 1), "is_individual": True}
        )
        w.add_to_batch(
            {"eid": "e2", "start_date": datetime(2022, 2, 1), "is_individual": False}
        )
    result = election_table.collect()
    assert result.shape[0] == 2
    assert result.schema == election_table.polars_schema


def test_record_writer_refuses_a_value_that_does_not_fit(election_table: Table):
    w = election_table.get_record_writer()
    w.add_to_batch(
        {"eid": "e1", "start_date": datetime(2022, 1, 1), "is_individual": 2}
    )
    with pytest.raises(TypeError):
        w.close()
    assert not election_table.is_populated()


def test_record_writer_rejects_bad_schema(election_table: Table):
    w = election_table.get_record_writer()
    with pytest.raises(UnknownKeyError, match="bonus"):
        w.add_to_batch({"eid": "e1", "start_date": datetime(2022, 1, 1), "bonus": 1})


def test_record_writer_types_batches_by_the_schema(tmp_path: Path):
    table = Table(Ballot, tmp_path / "ballots")
    late = [{"bid": i, "kind": "booth", "note": None} for i in range(200)]
    with table.get_record_writer() as w:
        for record in [*late, {"bid": 200, "kind": "postal", "note": "late"}]:
            w.add_to_batch(record)
    assert table.collect().schema == table.polars_schema
    assert table.collect()["note"].null_count() == len(late)

    w = table.get_record_writer()
    w.add_to_batch({"bid": 0, "kind": "mail", "note": None})
    with pytest.raises(pl.exceptions.InvalidOperationError):
        w.close()  # an unknown category fails, never turns null


def test_writes_reject_nulls_in_non_nullable_columns(tmp_path: Path):
    table = Table(Ballot, tmp_path / "ballots")
    with pytest.raises(SchemaError, match=r"non-nullable columns \{'kind': 1\}"):
        table.write(
            pl.DataFrame({"bid": [1, 2], "kind": ["booth", None], "note": None})
        )
    w = table.get_record_writer()
    w.add_to_batch({"bid": 1, "note": "no kind"})
    with pytest.raises(SchemaError, match="non-nullable"):
        w.close()


def test_df_writer_validates(election_table: Table):
    with election_table.get_df_writer() as w:
        w.add_to_batch(SAMPLE_ELECTIONS)
    assert election_table.collect().shape[0] == 3

    bad = election_table.get_df_writer()
    bad.add_to_batch(SAMPLE_ELECTIONS.with_columns(pl.lit("x").alias("bonus")))
    with pytest.raises(SchemaError, match="unexpected columns"):
        bad.close()


def test_column_names(election_table: Table):
    assert election_table.column_names == ["eid", "start_date", "is_individual"]


def test_polars_schema(election_table: Table):
    schema = election_table.polars_schema
    assert schema["eid"] == pl.Utf8()
    assert schema["is_individual"] == pl.Boolean()
