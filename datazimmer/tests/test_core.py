"""Focused unit tests for config, pipeline, table, validate and the CLI."""

import subprocess
import sys
from contextlib import contextmanager
from importlib import import_module
from pathlib import Path
from typing import Annotated, Literal

import polars as pl
import pytest

from datazimmer import (
    Config,
    Depot,
    DzAswan,
    Entity,
    Index,
    Pipeline,
    SchemaError,
    Table,
    UnfinishedStepError,
    ValidationError,
    cli,
    entity_metadata,
    get_index_columns,
    get_polars_schema,
    schema_codegen,
    to_json_schema,
    validate,
)
from datazimmer.cli import main
from datazimmer.config import STATE_DIR, ConfigError
from datazimmer.pipeline import HASH_FILE, PipelineError
from datazimmer.remote import Manifest, TableManifest

validate_module = import_module("datazimmer.validate")  # the function shadows it

PYPROJECT = """
[project]
name = "demo"
version = "0.1.0"

[tool.datazimmer]
name = "demo"
version = "0.2.0"
package = "pkg"

[tool.datazimmer.remote]
kind = "s3"
url = "s3://bucket/data"

[tool.datazimmer.dependencies.elections]
source = "s3://bucket/data/electiondata"
version = "0.1.0"
"""


def test_config_load(tmp_path):
    (tmp_path / "pyproject.toml").write_text(PYPROJECT)
    config = Config.load(tmp_path)
    assert (config.name, config.version, config.package) == ("demo", "0.2.0", "pkg")
    assert config.remote.kind == "s3"
    dep = config.get_dependency("elections")
    assert dep.source.endswith("electiondata") and dep.version == "0.1.0"


def test_config_missing_table(tmp_path):
    (tmp_path / "pyproject.toml").write_text("[project]\nname='x'\n")
    with pytest.raises(ConfigError):
        Config.load(tmp_path)


class Thing(Entity):
    tid: Annotated[str, Index]
    n: int


def test_pipeline_force_and_skip(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    table = Table(Thing, "data/thing")
    pipe = Pipeline()
    calls = []

    @pipe.step(outputs=[table])
    def build():
        calls.append(1)
        table.write(pl.DataFrame({"tid": ["a"], "n": [1]}))

    assert pipe.run() == ["build"]
    assert pipe.run() == []  # skipped
    assert pipe.run(force=True) == ["build"]  # forced
    assert len(calls) == 2


def test_pipeline_rejects_duplicate_step_names():
    pipe = Pipeline()
    pipe.step()(lambda: None)
    with pytest.raises(PipelineError, match="duplicate"):
        pipe.step()(lambda: None)


def test_pipeline_records_each_step_on_success(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    a, b = Table(Thing, "data/a"), Table(Thing, "data/b")
    pipe = Pipeline()
    fail = [True]

    @pipe.step(outputs=[a])
    def build_a():
        a.write(pl.DataFrame({"tid": ["x"], "n": [1]}))

    @pipe.step(inputs=[a], outputs=[b])
    def build_b():
        if fail[0]:
            raise RuntimeError("boom")
        b.write(a.collect())

    with pytest.raises(RuntimeError):
        pipe.run()
    fail[0] = False
    assert pipe.run() == ["build_b"]  # build_a's success survived the failure


def test_pipeline_detects_cycle(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    a, b = Table(Thing, "data/a"), Table(Thing, "data/b")
    pipe = Pipeline()

    @pipe.step(inputs=[b], outputs=[a])
    def sa():
        pass

    @pipe.step(inputs=[a], outputs=[b])
    def sb():
        pass

    with pytest.raises(PipelineError, match="cycle"):
        pipe.run()


def test_pipeline_step_ordering_dependency(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    table = Table(Thing, "data/thing")
    pipe = Pipeline()
    order = []

    @pipe.step(outputs=[])  # produces no table, only a side effect
    def collect():
        order.append("collect")

    @pipe.step(inputs=[collect], outputs=[table])  # ordering dep on a step
    def build():
        order.append("build")
        table.write(pl.DataFrame({"tid": ["a"], "n": [1]}))

    assert pipe.run() == ["collect", "build"]  # collect ordered first
    assert order == ["collect", "build"]
    assert pipe.run() == []  # both skip when unchanged


def test_pipeline_rejects_unknown_input():
    with pytest.raises(PipelineError, match="input 42"):
        Pipeline().step(inputs=[42])(lambda: None)
    with pytest.raises(PipelineError, match="output 42"):
        Pipeline().step(outputs=[42])(lambda: None)


def _chain(tmp_path, monkeypatch) -> Pipeline:
    """``a`` (reads raw.txt) -> ``b`` -> ``c`` (writes out/c/), and ``d`` (reads
    other.txt, writes out/d.txt) beside them."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "raw.txt").write_text("1")
    (tmp_path / "other.txt").write_text("1")
    ta, tb = Table(Thing, "data/a"), Table(Thing, "data/b")
    pipe = Pipeline()

    @pipe.step(inputs=["raw.txt"], outputs=[ta])
    def a():
        ta.write(pl.DataFrame({"tid": ["x"], "n": [1]}))

    @pipe.step(inputs=[ta], outputs=[tb])
    def b():
        tb.write(ta.collect())

    @pipe.step(inputs=[tb], outputs=["out/c"])
    def c():
        (tmp_path / "out/c").mkdir(parents=True, exist_ok=True)
        (tmp_path / "out/c/report.md").write_text("report")

    @pipe.step(inputs=["other.txt"], outputs=["out/d.txt"])
    def d():
        (tmp_path / "out/d.txt").write_text("d")

    return pipe


def _edit(path: str) -> None:
    Path(path).write_text(Path(path).read_text() + "1")


def test_pipeline_runs_named_steps_with_their_stale_upstream(tmp_path, monkeypatch):
    pipe = _chain(tmp_path, monkeypatch)
    assert pipe.run(["b"]) == ["a", "b"]
    assert pipe.run(["b"]) == []
    assert pipe.run(["c", "b"]) == ["c"]
    for path in ("raw.txt", "other.txt"):
        _edit(path)
    assert pipe.run(["c"]) == ["a", "b", "c"]
    assert pipe.run(["c"], force=True) == ["c"]  # never the upstream
    assert pipe.run() == ["d"]
    with pytest.raises(PipelineError, match=r"no steps \['e'\]"):
        pipe.run(["b", "e"])


def test_pipeline_runs_the_dependents_of_named_steps(tmp_path, monkeypatch):
    pipe = _chain(tmp_path, monkeypatch)
    pipe.run()
    _edit("raw.txt")
    assert pipe.run(["a"]) == ["a"]
    assert pipe.run(["a"], downstream=True) == ["b", "c"]
    assert pipe.run(["b"], downstream=True, force=True) == ["b", "c"]
    with pytest.raises(PipelineError, match="take step names"):
        pipe.run(downstream=True)


def test_pipeline_runs_named_steps_on_their_inputs_as_they_are(tmp_path, monkeypatch):
    pipe = _chain(tmp_path, monkeypatch)
    pipe.run()
    (tmp_path / STATE_DIR / HASH_FILE).unlink()  # outputs made outside the pipeline
    assert pipe.run(["c"], upstream=False) == ["c"]
    assert pipe.run(["c"], upstream=False) == []
    assert pipe.run(["b"]) == ["a", "b"]
    assert pipe.run(["c"], upstream=False) == ["c"]  # its upstream ran since
    with pytest.raises(PipelineError, match="take step names"):
        pipe.run(upstream=False)


def _dies_midway(tmp_path, monkeypatch) -> tuple[Pipeline, dict, Table]:
    """``build`` writes five rows through a record writer, dying after three while
    ``fail["on"]``; ``total`` counts them."""
    monkeypatch.chdir(tmp_path)
    rows, totals = Table(Thing, "data/rows"), Table(Thing, "data/totals")
    pipe, fail = Pipeline(), {"on": False}

    @pipe.step(outputs=[rows])
    def build():
        rows.purge()
        with rows.get_record_writer() as writer:
            for i in range(5):
                if fail["on"] and i == 3:
                    raise RuntimeError("parse died")
                writer.add_to_batch({"tid": str(i), "n": i})

    @pipe.step(inputs=[rows], outputs=[totals])
    def total():
        totals.write(pl.DataFrame({"tid": ["all"], "n": [rows.collect().height]}))

    return pipe, fail, totals


def test_a_no_upstream_run_refuses_an_upstream_that_did_not_finish(
    tmp_path, monkeypatch
):
    pipe, fail, totals = _dies_midway(tmp_path, monkeypatch)
    pipe.run()
    fail["on"] = True
    with pytest.raises(RuntimeError, match="parse died"):
        pipe.run(["build"], force=True)
    with pytest.raises(UnfinishedStepError, match=r"\['build'\]"):
        pipe.run(["total"], upstream=False)
    assert totals.collect()["n"].to_list() == [5]
    assert (pipe.unfinished(pipe.tables), pipe.unfinished([totals])) == (["build"], [])
    fail["on"] = False
    assert pipe.run(["build"]) == ["build"]
    assert pipe.run(["total"], upstream=False) == []  # made from the same fingerprint


def test_publish_refuses_and_validate_warns_of_an_unfinished_step(
    tmp_path, monkeypatch, capsys
):
    pipe, fail, _ = _dies_midway(tmp_path, monkeypatch)
    (tmp_path / "pyproject.toml").write_text(PYPROJECT)
    monkeypatch.setattr(cli, "_load_pipeline", lambda config: pipe)
    pipe.run()
    fail["on"] = True
    with pytest.raises(RuntimeError, match="parse died"):
        pipe.run(["build"], force=True)
    with pytest.raises(UnfinishedStepError, match=r"\['build'\]"):
        main(["publish"])
    assert main(["validate"]) == 0
    assert main(["sql", "--constr", f"sqlite:///{tmp_path / 'db.sqlite'}"]) == 0
    warned = capsys.readouterr().err
    assert warned.count("['build'] started and did not finish") == 2


def test_pipeline_reruns_a_step_whose_path_output_is_gone(tmp_path, monkeypatch):
    pipe = _chain(tmp_path, monkeypatch)
    pipe.run()
    (tmp_path / "out/c/report.md").unlink()
    (tmp_path / "out/d.txt").unlink()
    assert pipe.run() == ["c", "d"]  # an empty directory is no output
    assert pipe.run() == []


def test_pipeline_orders_a_path_input_after_its_producer(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    pipe = Pipeline()

    @pipe.step(inputs=["out/report/table.csv"])
    def read():
        assert (tmp_path / "out/report/table.csv").read_text() == "1"

    @pipe.step(outputs=["out/report"])
    def write():
        (tmp_path / "out/report").mkdir(parents=True)
        (tmp_path / "out/report/table.csv").write_text("1")

    assert pipe.run() == ["write", "read"]


STEP_PACKAGE = {
    "__init__.py": "",
    "pipe.py": "from datazimmer import Pipeline\n\npipeline = Pipeline()\n",
    "deep.py": "SCALE = 1\n",
    "helpers.py": "from .deep import SCALE\n\n\ndef value():\n    return SCALE\n",
    "a.py": (
        "from .pipe import pipeline\n\n\n"
        "@pipeline.step()\ndef a():\n    from .helpers import value\n\n    value()\n\n\n"
        "@pipeline.step()\ndef a2():\n    pass\n"
    ),
    "b.py": "from .pipe import pipeline\n\n\n@pipeline.step()\ndef b():\n    pass\n",
}


SHARED_STEP_PACKAGE = {
    "__init__.py": "",
    "steps.py": (
        "from datazimmer import Pipeline\n\npipeline = Pipeline()\n\n"
        "for name in ('x', 'y'):\n\n"
        "    def build():\n        return 1\n\n"
        "    build.__name__ = name\n"
        "    pipeline.step()(build)\n"
    ),
}


@contextmanager
def _step_package(tmp_path, monkeypatch, name: str, files: dict[str, str]):
    """An importable package of step modules under tmp_path, forgotten on exit."""
    pkg = tmp_path / name
    pkg.mkdir()
    for file, text in files.items():
        (pkg / file).write_text(text)
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        yield pkg
    finally:
        for module in [m for m in sys.modules if m.partition(".")[0] == name]:
            del sys.modules[module]


def _edit_and_run(pipe: Pipeline, path: Path, old: str, new: str) -> list[str]:
    path.write_text(path.read_text().replace(old, new))
    return pipe.run()


def test_pipeline_reruns_steps_reaching_an_edited_module(tmp_path, monkeypatch):
    with _step_package(tmp_path, monkeypatch, "fp_pkg", STEP_PACKAGE) as pkg:
        import_module("fp_pkg.a"), import_module("fp_pkg.b")
        pipe = import_module("fp_pkg.pipe").pipeline
        assert pipe.run() == ["a", "a2", "b"]
        assert pipe.run() == []
        # reached through helpers
        assert _edit_and_run(pipe, pkg / "deep.py", "1", "2") == ["a", "a2"]
        # another step: only itself
        assert _edit_and_run(pipe, pkg / "a.py", "pass", "return") == ["a2"]
        assert _edit_and_run(pipe, pkg / "b.py", "pass", "return") == ["b"]


def test_pipeline_reruns_steps_made_from_one_edited_definition(tmp_path, monkeypatch):
    with _step_package(tmp_path, monkeypatch, "shared_pkg", SHARED_STEP_PACKAGE) as pkg:
        pipe = import_module("shared_pkg.steps").pipeline
        assert pipe.run() == ["x", "y"]
        assert pipe.run() == []
        assert _edit_and_run(pipe, pkg / "steps.py", "return 1", "return 2") == [
            "x",
            "y",
        ]


def test_pipeline_runs_steps_defined_in_a_package_main(tmp_path):
    pkg = tmp_path / "main_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "helpers.py").write_text("VALUE = 1\n")
    (pkg / "__main__.py").write_text(
        "from datazimmer import Pipeline\n\nfrom .helpers import VALUE\n\n"
        "pipeline = Pipeline()\n\n\n"
        "@pipeline.step()\ndef only():\n    return VALUE\n\n\n"
        "print(pipeline.run())\n"
    )

    def run() -> str:
        command = [sys.executable, "-m", "main_pkg"]
        done = subprocess.run(
            command, cwd=tmp_path, capture_output=True, text=True, check=True
        )
        return done.stdout.strip()

    assert run() == "['only']"
    assert run() == "[]"
    (pkg / "helpers.py").write_text("VALUE = 2\n")
    assert run() == "['only']"


def test_pipeline_keeps_inputs_given_as_an_iterator(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    pipe = Pipeline()

    @pipe.step(inputs=iter(["out/made.txt"]))
    def read():
        assert (tmp_path / "out/made.txt").read_text() == "1"

    @pipe.step(outputs=["out/made.txt"])
    def write():
        (tmp_path / "out").mkdir()
        (tmp_path / "out/made.txt").write_text("1")

    assert pipe.run() == ["write", "read"]


def test_pipeline_follows_the_producers_under_a_directory_input(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "raw.txt").write_text("1")
    pipe = Pipeline()

    @pipe.step(inputs=["out/reports"], outputs=["out/summary.txt"])
    def summarize():
        report = (tmp_path / "out/reports/b.txt").read_text()
        (tmp_path / "out/summary.txt").write_text(report)

    @pipe.step(inputs=["raw.txt"], outputs=["out/reports/b.txt"])
    def report():
        (tmp_path / "out/reports").mkdir(parents=True, exist_ok=True)
        (tmp_path / "out/reports/b.txt").write_text((tmp_path / "raw.txt").read_text())

    assert pipe.run() == ["report", "summarize"]
    assert pipe.run() == []
    _edit("raw.txt")
    assert pipe.run() == ["report", "summarize"]
    assert (tmp_path / "out/summary.txt").read_text() == "11"


def test_pipeline_depot_input_reruns_on_a_new_run(tmp_path, monkeypatch):
    pytest.importorskip("aswan")
    from aswan.constants import DEPOT_ROOT_ENV_VAR

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(DEPOT_ROOT_ENV_VAR, str(tmp_path / "depots"))

    class Collector(DzAswan):
        name = "probe-depot"

    pipe = Pipeline()

    @pipe.step(inputs=[Collector])
    def parse():
        pass

    @pipe.step(inputs=[Depot(Collector.name)])
    def parse_again():
        pass

    with pytest.raises(PipelineError, match="no saved runs"):
        pipe.run()
    runs = tmp_path / "depots" / Collector.name / "runs"
    (runs / "1.0-a").mkdir(parents=True)
    assert pipe.run() == ["parse", "parse_again"]
    assert pipe.run() == []
    (runs / "2.0-b").mkdir()
    assert pipe.run() == ["parse", "parse_again"]


def test_validate_duplicate_index(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    table = Table(Thing, "data/thing")
    table._repo.replace_all(pl.DataFrame({"tid": ["a", "a"], "n": [1, 2]}))
    with pytest.raises(ValidationError, match="not unique"):
        validate([table])


class Shard(Entity):
    sid: Annotated[str, Index]
    part: str


@pytest.mark.parametrize("keys_per_pass", [1, validate_module.KEYS_PER_PASS])
def test_validate_counts_duplicates_across_partitions(
    tmp_path, monkeypatch, keys_per_pass
):
    monkeypatch.setattr(validate_module, "KEYS_PER_PASS", keys_per_pass)
    table = Table(Shard, tmp_path / "shard", partition_cols=["part"])
    rows = {"sid": ["a", "a", "b", "b", "c"], "part": ["p", "q", "p", "p", "q"]}
    table._repo.replace_all(pl.DataFrame(rows))
    with pytest.raises(ValidationError, match="2 duplicate rows"):
        validate([table])


class Pairing(Entity):
    a: Annotated[str, Index]
    b: Annotated[int, Index]
    n: int


def test_table_upserts_on_composite_index(tmp_path):
    table = Table(Pairing, tmp_path / "pairing")
    table.write(pl.DataFrame({"a": ["y", "x", "x"], "b": [1, 2, 1], "n": [0, 0, 0]}))
    table.replace(pl.DataFrame({"a": ["x", "z"], "b": [2, 0], "n": [5, 7]}))
    assert table.collect().rows() == [
        ("x", 1, 0),
        ("x", 2, 5),
        ("y", 1, 0),
        ("z", 0, 7),
    ]


def test_validate_unpopulated_table(tmp_path):
    table = Table(Pairing, tmp_path / "pairing")
    assert table.n_rows() == 0
    validate([table])


def test_validate_custom_check(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    table = Table(Thing, "data/thing")
    table.write(pl.DataFrame({"tid": ["a"], "n": [-5]}))

    def no_negatives(tables):
        if tables["Thing"].collect()["n"].min() < 0:
            return "Thing.n has negatives"
        return None

    with pytest.raises(ValidationError, match="negatives"):
        validate([table], checks=[no_negatives])


def test_tables_need_unique_names(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SchemaError, match="two tables"):
        validate([Table(Thing, "a/thing"), Table(Thing, "b/thing")])


def test_cli_init_and_run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert main(["init", "proj"]) == 0
    assert (tmp_path / "proj" / "pyproject.toml").exists()
    assert "proj" in (tmp_path / "proj" / "pyproject.toml").read_text()

    monkeypatch.chdir(tmp_path / "proj")
    assert main(["run"]) == 0  # template pipeline builds records
    assert main(["run", "build", "--downstream", "--no-upstream", "--force"]) == 0
    with pytest.raises(PipelineError, match="no steps"):
        main(["run", "nope"])
    assert main(["validate"]) == 0


@pytest.mark.parametrize("failure", [ImportError("broken"), SystemExit("no pipeline")])
def test_step_name_completion_survives_a_project_that_does_not_load(
    tmp_path, monkeypatch, failure
):
    monkeypatch.chdir(tmp_path)
    assert main(["init", "proj"]) == 0
    monkeypatch.chdir(tmp_path / "proj")

    def fail(config):
        raise failure

    monkeypatch.setattr(cli, "_load_pipeline", fail)
    assert cli._step_names() == []


class Org(Entity):
    org_id: Annotated[str, Index]
    name: str


class Member(Entity):
    member_id: Annotated[str, Index]
    org: Org | None  # nullable foreign key


class Membership(Entity):
    member: Annotated[Member, Index]
    org: Annotated[Org, Index]
    role: str


def _codegen(*entities: type[Entity]) -> dict:
    tables = {
        e.__name__: TableManifest(e.__name__, 0, 0, "", entity_metadata(e), [])
        for e in entities
    }
    code = schema_codegen(Manifest("demo", "1.0.0", tables))
    ns: dict = {}
    exec(compile(code, "<codegen>", "exec"), ns)  # noqa: S102
    return ns


def test_schema_codegen_roundtrips_nullable_fk():
    from datazimmer import get_foreign_keys

    (fk,) = get_foreign_keys(_codegen(Org, Member)["Member"])
    assert fk.target_entity == "Org"
    assert fk.nullable is True  # the `| None` survives the round-trip


def test_schema_codegen_stubs_unpublished_targets():
    ns = _codegen(Membership)  # Member and Org are not in the manifest
    assert [c.name for c in get_index_columns(ns["Membership"])] == [
        c.name for c in get_index_columns(Membership)
    ]


class Precinct(Entity):
    pid: Annotated[str, Index]
    kind: Literal["urban", "rural"]


def test_literal_field_is_an_enum_column(tmp_path):
    table = Table(Precinct, tmp_path / "precinct")
    table.write(pl.DataFrame({"pid": ["a", "b"], "kind": ["urban", "rural"]}))
    assert table.collect().schema["kind"] == pl.Enum(["urban", "rural"])
    with pytest.raises(pl.exceptions.InvalidOperationError):
        table.append(pl.DataFrame({"pid": ["c"], "kind": ["suburban"]}))
    assert to_json_schema(Precinct)["properties"]["kind"]["enum"] == ["urban", "rural"]
    assert get_polars_schema(_codegen(Precinct)["Precinct"]) == get_polars_schema(
        Precinct
    )
