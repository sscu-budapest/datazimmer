"""``dz`` command line: typed handlers dispatched by protocli.

``dz --help-all`` prints every command's usage; ``dz --complete`` serves shell
completion.
"""

import json
import shutil
import sys
from pathlib import Path
from typing import Annotated

from protocli import FILES, Complete, Dispatcher

from .config import Config, ConfigError
from .pipeline import Pipeline, UnfinishedStepError
from .sql import DEFAULT_DB, DEFAULT_ERD
from .table import Table


def _dependency_sources() -> list[str]:
    try:
        return [dep.source for dep in Config.load().dependencies]
    except ConfigError:
        return []


def _step_names() -> list[str]:
    """Completion candidates; a project that does not load completes nothing."""
    try:
        return [step.name for step in _load_pipeline(Config.load()).steps]
    except (ConfigError, ImportError, SystemExit):
        return []


Source = Annotated[str, Complete(_dependency_sources)]
StepName = Annotated[str, Complete(_step_names)]
OutPath = Annotated[str, FILES]


def _cmd_run(
    *steps: StepName,
    force: bool = False,
    downstream: bool = False,
    no_upstream: bool = False,
) -> None:
    """Execute the pipeline, skipping unchanged steps.

    Args:
        steps: run these and the steps their inputs come from; every step when
            none are named
        force: re-run the named steps (every step when none are named) and,
            with --downstream, their dependents
        downstream: also run the steps reading the named steps' outputs,
            transitively
        no_upstream: take the named steps' inputs as they are, running no
            other step for them
    """
    config = Config.load()
    ran = _load_pipeline(config).run(
        steps,
        force=force,
        downstream=downstream,
        upstream=not no_upstream,
        state_dir=config.state_dir,
    )
    print(f"ran: {ran}" if ran else "nothing to run (all steps up to date)")


def _cmd_collect(
    *names: str, force: bool = False, status: bool = False, resume: bool = False
) -> int | None:
    """Run the due collectors of the modules listed under ``collectors``.

    Args:
        names: depots to collect now, whatever their cadence
        force: run every collector with a cadence, due or not
        status: print each collector's cadence, last attempt and due state; run none
        resume: continue the named depots' interrupted runs instead of starting new ones
    """
    from .aswan_integration import collect, collector_states

    config = Config.load()
    if status:
        for state in collector_states(config):
            print(state)
        return None
    ran, failed = collect(config, names, force=force, resume=resume)
    print(f"ran: {ran}" if ran else "nothing due")
    if failed:
        print(f"failed: {failed}", file=sys.stderr)
        return 1
    return None


def _cmd_publish() -> None:
    """Upload tables + manifest to the remote; refused while a step producing
    one of them did not finish its last run."""
    from .remote import publish

    config = Config.load()
    tables = _finished_tables(config, outputs=True, refuse=True)
    manifest = publish(config, tables)
    print(f"published {config.name} v{config.version}: {list(manifest.tables)}")


def _cmd_pull(
    source: Source,
    *,
    version: str | None = None,
    dest: Annotated[str | None, FILES] = None,
) -> None:
    """Download a published project.

    Args:
        source: project URL or path
        version: published version, the latest when omitted
        dest: target directory, the pull cache when omitted
    """
    from .remote import pull

    print(f"pulled to {pull(source, version, dest)}")


def _cmd_validate() -> None:
    """Check index uniqueness + foreign-key integrity; warns of tables a step that
    did not finish its last run produces."""
    from .validate import validate

    validate(_finished_tables(Config.load(), outputs=False, refuse=False))
    print("ok")


def _cmd_sql(*, constr: str = DEFAULT_DB) -> None:
    """Load all tables into a relational database; warns of tables a step that did
    not finish its last run produces.

    Args:
        constr: SQLAlchemy connection string
    """
    from .sql import to_sql

    to_sql(_finished_tables(Config.load(), outputs=False, refuse=False), constr)
    print(f"loaded into {constr}")


def _cmd_draw(*, out: OutPath = DEFAULT_ERD) -> None:
    """Write a Mermaid ER diagram.

    Args:
        out: markdown file to write
    """
    from .sql import draw

    print(f"wrote {draw(_load_pipeline(Config.load()).tables, out)}")


def _cmd_schema_export(*, out: OutPath = "schemas") -> None:
    """Write a JSON Schema per entity.

    Args:
        out: directory to write into
    """
    from .schema import to_json_schema

    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    for table in _load_pipeline(Config.load()).tables:
        schema = to_json_schema(table.entity)
        (out_dir / f"{table.name}.json").write_text(json.dumps(schema, indent=2))
    print(f"wrote schemas to {out_dir}")


def _cmd_schema_codegen(
    source: Source, *, version: str | None = None, out: OutPath = "-"
) -> None:
    """Generate Entity classes from a published manifest.

    Args:
        source: project URL or path
        version: published version, the latest when omitted
        out: file to write, stdout for -
    """
    from .remote import fetch_manifest, schema_codegen

    code = schema_codegen(fetch_manifest(source, version))
    if out == "-":
        print(code)
    else:
        Path(out).write_text(code)
        print(f"wrote {out}")


def _cmd_init(name: str) -> int | None:
    """Scaffold a new project.

    Args:
        name: project name, also the directory created
    """
    template = Path(__file__).parent / "_template"
    dest = Path(name)
    if dest.exists():
        print(f"{dest} already exists", file=sys.stderr)
        return 1
    shutil.copytree(template, dest)
    pyproj = dest / "pyproject.toml"
    pyproj.write_text(pyproj.read_text().replace("{{name}}", name))
    print(f"created {dest}")


def _finished_tables(config: Config, *, outputs: bool, refuse: bool) -> list[Table]:
    """The pipeline's output tables, or all its tables, once no step producing
    one is unfinished: refused with UnfinishedStepError, or warned of."""
    pipeline = _load_pipeline(config)
    tables = pipeline.output_tables if outputs else pipeline.tables
    if steps := pipeline.unfinished(tables, state_dir=config.state_dir):
        error = UnfinishedStepError(steps)
        if refuse:
            raise error
        print(f"warning: {error}", file=sys.stderr)
    return tables


def _load_pipeline(config: Config) -> Pipeline:
    module = config.import_module(config.package)
    pipeline = getattr(module, "pipeline", None)
    if not isinstance(pipeline, Pipeline):
        raise SystemExit(
            f"package {config.package!r} must expose a module-level `pipeline = Pipeline()`"
        )
    return pipeline


main = Dispatcher(
    "dz",
    {
        "run": _cmd_run,
        "collect": _cmd_collect,
        "publish": _cmd_publish,
        "pull": _cmd_pull,
        "validate": _cmd_validate,
        "sql": _cmd_sql,
        "draw": _cmd_draw,
        "schema": Dispatcher(
            "dz schema",
            {"export": _cmd_schema_export, "codegen": _cmd_schema_codegen},
            doc="JSON Schema export / Entity codegen",
        ),
        "init": _cmd_init,
    },
).run
