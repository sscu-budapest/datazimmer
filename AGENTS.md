# datazimmer

Scientific data pipeline orchestrator: typed entity schemas → schema-validated polars tables → explicit pipelines → versioned publish/consume by URL. Core deps are polars, sqlalchemy, shackleton, sqlmermaid and protocli; everything else is an optional extra.

## Where to look

- `datazimmer/schema.py` — `Entity` (plain annotated classes, never instantiated) + `Annotated[str, Index]`. `get_columns` flattens an entity-typed field into prefixed FK columns (`breed` → `breed__breed_id`), expanding only the target's index fields, so self-references terminate. A `Literal` of strings is a categorical column (`pl.Enum`, JSON-Schema `enum`, manifest `categories`). `entity_metadata` is what the other modules derive from. An unsupported type or an FK to an index-less entity raises `SchemaError`.
  - `Col(hint)` declares a field by value; `_hints` reads `Col`s from each class's `vars` alongside `get_type_hints`, base classes first, and reads annotations only through `inspect.get_annotations`, so PEP 649's lazy annotations (3.14) change nothing. A class mixing annotated and `Col` fields raises `SchemaError`, since their relative order is unknowable. A string hint is `eval`'d in the class's module.
  - `Col.__get__` serves a cached `ColumnName` (a `str`): the field, an FK's flattened column, or for an FK to a composite index its prefix; `ColumnName.__getattr__` walks the target's index fields (`Recount.candidacy.election`), so a key field named like a `str` method (`index`, `count`) is shadowed there.
- `datazimmer/table.py` — `Table` wraps shackleton's `TableRepo` with the entity's whole index as `id_col`: files stay sorted by it and `replace` upserts on it. Every write checks the column set, coerces dtypes (unknown Enum categories fail) and refuses nulls in non-nullable columns (null counts of the prepared frame); reads are `pl.LazyFrame`, empty and typed when unpopulated. `get_record_writer` is shackleton's `RecordWriter` with the table's own dtypes as its `schema` (the batch build rejects a value that does not fit, an unknown category included; shackleton refuses a key outside it) and the validating flush. `Table.name` (the path's last component) is also the SQL and manifest name; `tables_by_name` rejects duplicates.
- `datazimmer/pipeline.py` — `Pipeline` + `@pipeline.step(inputs=, outputs=)`; an input is a `Table`, a `Depot` or `DzAswan` collector (class or instance), a path or another step, an output a `Table` or a path, and anything else raises `PipelineError` at declaration, except a function that is not a step, which fails only when the pipeline runs. Steps run in topo order; one is skipped when its blake2b fingerprint (code + inputs' fingerprints) matches `HASH_FILE` under the state dir and its outputs exist (`_present`: a populated table, a file, a directory holding a file). A step is marked unfinished (`null` in `HASH_FILE`) before it starts and its fingerprint recorded as soon as it succeeds. `unfinished(reads)` names the producers of what `reads` holds that are marked so, their outputs possibly partial (shackleton flushes a writer whose body raised, and a step can die between tables): `run(upstream=False)` raises `UnfinishedStepError` for the targets' upstream, and the CLI's `_finished_tables` refuses `dz publish` and warns `dz validate` and `dz sql`. A step never run, or a state file deleted, is not unfinished: such inputs are taken as they are.
  - Producers are keyed by resolved path, tables and path outputs alike; a table or path input depends on the step producing it or a directory above it (`_upstream`), and takes in that step's *recorded* fingerprint, the one its outputs on disk were made with. In a full run that equals the computed one; with `upstream=False` an upstream left stale keeps its old one, so the target re-runs once the upstream's recorded fingerprint changes (a re-run under `force` or for missing outputs records the same one).
  - `run(steps, downstream=, upstream=, force=)`: `_targets` is the named steps (all when none), with `downstream` their transitive dependents; with `upstream` the steps run are the targets' transitive upstream too (`_reach` over the dependency names). `force` applies to the targets only. A name not in the pipeline raises before anything runs, and so do `downstream` and `upstream=False` without names.
  - Code (`_Code`): the step module's source plus every module of its top-level package reachable by static imports (`ast`, function-level ones included; `from pkg import sub` counts only `sub`), with the other steps' `inspect.getsource` text cut out. Module granularity errs toward false re-runs (a helper edit re-runs every step whose closure holds it), never missed ones; a step module importing the module that imports every step module puts the whole package in each closure.
  - A depot input (`Depot`, or a collector as `Depot(collector.name)`, `_as_depot`) hashes `Depot.run_ids()` (a directory listing of the depot's `runs/`); an empty depot fails the step.
- `datazimmer/_hashing.py` — the file/tree blake2b digest shared by pipeline fingerprints and manifest checksums.
- `datazimmer/remote.py` — `Manifest` + local/ssh/s3/http `Backend`s (http is read-only). `publish` writes `{project}/{version}/` (manifest + one dir per table) and `{project}/latest.json`; `load` scans the manifest's files lazily by URL (ssh downloads first; http needs Range support); `schema_codegen` regenerates `Entity` source from a manifest, stubbing FK targets it does not publish.
- `datazimmer/sql.py` — entities → SQLAlchemy `MetaData` (PK from index, FK from entity fields); `to_sql` drops, recreates and loads parents before children; `draw` renders Mermaid via sqlmermaid.
- `datazimmer/validate.py` — index uniqueness + FK integrity, then custom checks. Each check is its own `collect(engine="streaming")` over the key columns, run one after another, so peak memory is one check's: uniqueness takes `n_unique` of the index struct per hash bucket (`KEYS_PER_PASS` rows each, one scan of the index columns per bucket), an FK is an anti-join holding only the target's keys.
- `datazimmer/config.py` — `Config.load` reads `[tool.datazimmer]` from `pyproject.toml`, the only config source; `Config.import_module` imports a project module with the project root on `sys.path`.
- `datazimmer/cli.py` — `dz`: typed `_cmd_*` handlers dispatched by protocli, per-flag help from each handler's `Args:` docstring, `schema export|codegen` as a nested `Dispatcher`. Commands that need the pipeline import the module-level `pipeline` of `config.package`.
- `datazimmer/aswan_integration.py` — `DzAswan` (`run` pulls, scrapes, saves and pushes the depot; `resume` continues the interrupted current run through aswan's `continue_run(conn_error=True, sess_broken=True)`, never pulling first, and refuses a depot without one; `events` reads parsed rows); `Depot(name)` is a depot as a step input, collected by a `DzAswan` or by nothing, whose `run_ids` lists saved runs without building a `Project`; and `dz collect`: `find_collectors` takes the named subclasses defined in the `collectors` modules, `cadence` makes one due, and attempts go to `ATTEMPTS_FILE` under the state dir, so a failing collector retries once per cadence; `--resume` applies to the named collectors only and counts as an attempt. The module imports aswan only inside methods, so `pipeline` imports it and the core still imports without aswan.
- `datazimmer/zenodo.py` — `ZenodoDeposit`, a minimal Zenodo REST deposition; no CLI command yet.
- `datazimmer/_template/` — the scaffold `dz init` copies.
- `datazimmer/tests/` — the core unit suite.
- `dogshow/` — the canonical example and the cross-package end-to-end suite: a small star schema exercising every feature, against a locally served site (see its README).

## Architecture in one sentence

`Entity` subclasses are pure schema descriptors → `schema.py` flattens them to columns/FKs/JSON-Schema → `Table` persists schema-validated parquet via shackleton → `Pipeline` runs `@step`s in topo order with fingerprint skipping → `validate` / `sql` / `remote` consume the same `entity_metadata` to check integrity, materialize a relational + ER view, and publish/consume versioned datasets by URL.

## The ecosystem (sibling libraries)

datazimmer sits on small single-purpose libraries by the same author. `pyproject.toml` resolves them from PyPI, as CI and users do. To work against the local checkouts, run `uv sync --extra collect` (so aswan's own dependencies are installed), then `branb link ../../libs/shackleton ../sqlmermaid ../../libs/protocli ../../libs/aswan ../../libs/dirark ../../libs/atqo`; the link lasts until the venv is recreated, and `branb link` with no paths removes it. A fix that conceptually belongs in a sibling (a new primitive, an API ergonomics fix, a bug) goes **there**, not into a workaround here.

| Library | Role | Used by datazimmer as |
| --- | --- | --- |
| **shackleton** | Persistent polars table store: partitioned Parquet writes, sorted merge, lazy reads, schema evolution. | The storage under every `Table` (`TableRepo`, `HashPartitioner`). |
| **sqlmermaid** | Mermaid ER diagrams from SQLAlchemy metadata. | `sql.draw`. |
| **protocli** | Signature-driven argparse dispatcher: nested groups, `--help-all`, lazy shell completion. | The `dz` CLI. |
| **aswan** | Parallel web collection into a versioned, content-addressed depot. | `DzAswan`; the optional `[collect]` extra. |
| **dirark** | Content-addressed directory archival (tar.zst + SQLite index). | Transitive only: aswan's object store. |
| **atqo** | Async task queue with resource-aware scheduling. | Transitive only: aswan's parallel workers. |

Downstream, ~20 sscu-budapest data projects define entities + a pipeline against datazimmer and publish versioned datasets; `electiondata` is the first to migrate onto this stack.

## Documentation convention

Every repo in the ecosystem carries a `README.md` for users (what it is, install, quick start, API, concepts; example-driven, aswan's is the reference depth) and an `AGENTS.md` for developers and agents (module map, architecture, sibling relationships, conventions, sharp edges, how to test; an index into the source, not a tutorial, shaped like this file), with `CLAUDE.md` a symlink to `AGENTS.md`. Data projects get a README describing the dataset and a short AGENTS.md naming their entities, pipeline shape and remote.

## Conventions

- Python per `requires-python`, type hints throughout; `uv`, never pip; `ruff` with the line length from `[tool.ruff]` (CI runs `branb test`, which formats and lints before the suite).
- Optional features (`aswan`, `boto3`, `requests`) are extras imported lazily where used: the in-method imports of `DzAswan`, the in-handler imports in `cli.py`, `S3Backend.client`, `ZenodoDeposit`. The core must import without them.
- No metaclasses, no `&`-operator DSL, no pandas, no runtime codegen on the hot path; `schema_codegen` is opt-in.
- Fail loud and early with the module exceptions: `SchemaError`, `ConfigError`, `PipelineError` (`UnfinishedStepError` among them), `ValidationError`, `CollectError`. A record writer's key outside the table raises shackleton's `UnknownKeyError`, and an unknown category polars' `InvalidOperationError`, from `write`'s cast and from the record writer's batch build.
- Credentials are standard env vars (`AWS_ACCESS_KEY_ID`, `ZENODO_TOKEN`, …); no auth layer.

## Running

```bash
uv run pytest                  # core unit suite (datazimmer/tests)
cd dogshow && uv run pytest    # cross-package integration + e2e
cd dogshow && make showcase    # boots the local site + relay, runs the real dz CLI loop
```

CI runs the core suite against the siblings' PyPI releases, i.e. a venv without `branb link`. The dogshow is a separate uv project (own venv, a `dev` group with flask, moto, bs4, coverage) whose `[tool.uv.sources]` pins the sibling checkouts as editables (they are direct dogshow dependencies, since uv applies sources to direct dependencies only); the root `uv run pytest` does not collect it. Its remote is `local` (`_remote/`), so publish/pull need no external services.
