# datazimmer

[![pypi](https://img.shields.io/pypi/v/datazimmer.svg)](https://pypi.org/project/datazimmer/) [![DOI](https://zenodo.org/badge/doi/10.5281/zenodo.7499121.svg)](https://doi.org/10.5281/zenodo.7499121)

Scientific data pipeline orchestrator. Define typed entity schemas, build reproducible polars pipelines, validate foreign-key integrity, and publish versioned datasets consumed by URL.

Part of the [sscu-budapest](https://github.com/sscu-budapest) ecosystem for open scientific data.

## Install

```bash
uv add datazimmer
uv add "datazimmer[collect]"   # + aswan web collection
uv add "datazimmer[s3]"        # + S3 publishing/consumption
uv add "datazimmer[zenodo]"    # + Zenodo deposition
```

## Concepts

A project is one importable package exposing a module-level `pipeline`, configured by a `[tool.datazimmer]` table in `pyproject.toml`. Everything is plain classes, type hints and polars frames.

### Entities — typed schemas

```python
from typing import Annotated, Literal
from datazimmer import Entity, Index

class Breed(Entity):
    breed_id: Annotated[str, Index]   # index = unique key, sort order
    name: str
    origin: str | None                # nullable

class Dog(Entity):
    dog_id: Annotated[str, Index]
    name: str
    breed: Breed                      # foreign key -> breed__breed_id
    weight_kg: float
    sex: Literal["m", "f"]            # categorical -> pl.Enum
```

The index and the foreign keys drive SQL materialization, ER diagrams and published manifests.

A field can also be declared by value, as a `Col`. On the class it is then its column name, so every column is named once, in its entity, and `pl.col(Dog.weight_kg)` type-checks:

```python
from datazimmer import Col

class Dog(Entity):
    dog_id = Col(Annotated[str, Index])
    breed = Col(Breed)                # Dog.breed == "breed__breed_id"
    weight_kg = Col(float)

class Placement(Entity):
    show = Col(Annotated[Show, Index])
    dog = Col(Annotated[Dog, Index])

class Ribbon(Entity):
    placement = Col(Placement)        # a key to a composite index:
                                      # Ribbon.placement.dog == "placement__dog__dog_id"

lf.filter(pl.col(Dog.weight_kg) > 30).select(Dog.dog_id, Dog.breed)
```

A foreign key names its flattened column; one to a composite index names only the prefix of its columns, and `.<field>` names each of them. A string hint (`Col("Region | None")`) is a forward reference, like a string annotation. A class declares its fields either way, not both; a subclass may use the other.

### Tables — schema-validated parquet (via shackleton)

```python
from datazimmer import Table
breeds = Table(Breed, "data/breeds")
breeds.write(df)          # validated + dtype-coerced
breeds.replace(df)        # upsert on the index, composite or not
lf = breeds.read()        # polars LazyFrame
```

Files stay sorted by the entity's index. A write fails on a missing or unexpected column, an unknown category, or a null in a non-nullable column. `get_record_writer()` batches dicts into the table's dtypes (a key a record lacks is null), so a column whose first values are all null still takes its later values; a key outside the table raises shackleton's `UnknownKeyError` as the record is added, and a value that does not fit its column raises when the batch is built; `get_df_writer()` batches frames.

### Pipeline — explicit steps, hash-based skipping

```python
from datazimmer import Depot, Pipeline
pipeline = Pipeline()

@pipeline.step(outputs=[breeds, dogs])
def seed(): ...

@pipeline.step(inputs=[dogs, Depot("kennel-club-2019")], outputs=[breed_wins])
def aggregate(): ...

@pipeline.step(inputs=[breed_wins], outputs=["reports/wins"])  # a directory
def report(): ...
```

An input is a `Table`, a `Depot` or a `DzAswan` collector, a path, or another step; an output is a `Table` or a path (a file or a directory). `dz run` runs the steps in dependency order and skips one whose code and inputs are unchanged since it last succeeded and whose outputs exist: a table holding a file, a path naming a file or a directory holding one. Fingerprints are kept in the project's state dir (`config.STATE_DIR`).

- A step's code is the source of its module and of every module of the same top-level package it imports, directly or through others, less the other steps' functions: editing a helper re-runs each step that can reach it, editing a step re-runs that step, and either re-runs everything downstream.
- A produced table or path, or a path under a produced directory, carries its producer's fingerprint and orders the step after it; any other table or path is a digest of its files.
- A depot is its saved run ids: a saved aswan run never changes, so a new run re-runs the steps reading the depot without reading a byte of it. A collector input is its depot; `Depot(name)` names one no collector fills, such as a past collection kept read-only. A depot with no saved run fails the step.
- An output path counts by its presence, as a table does: deleting it, or every file in it, re-runs its step; editing a file in it does not. Whether an output is current is its step's fingerprint, so the pipeline never reads an output's bytes to decide.

`dz run <steps…>` runs the named steps and the stale steps their inputs come from, transitively, so they read current inputs; an unknown name fails before any step runs. `--downstream` adds the steps reading their outputs, transitively, with those steps' own stale upstream. `--no-upstream` runs none of the upstream and takes the inputs as they are: each step's fingerprint takes in the fingerprints its inputs were last made with, so a step run this way runs again once its upstream's fingerprint changes (an upstream re-run under `--force` or for missing outputs records the same one). `--downstream` and `--no-upstream` take step names, and `--no-upstream` refuses while a step its inputs come from started its last run and did not finish, since that step's outputs may be partial. `--force` re-runs the named steps and, with `--downstream`, their dependents, never the upstream added for them.

### Validate, publish, consume

```python
from datazimmer import Config, validate, publish, load, load_dependency
validate([breeds, dogs])                                  # uniqueness + FK integrity, in bounded memory
publish(Config.load(), [breeds, dogs])                    # versioned upload + manifest
lf = load("s3://bucket/datasets/dogshow", "breeds")       # lazy scan (local/s3/http)
lf = load_dependency(Config.load(), "elections", "precincts")  # a [tool.datazimmer.dependencies] entry
```

A consumer needs only the URL: the manifest carries each table's schema and files. `dz schema codegen` turns it into typed `Entity` classes when you want them.

### Collection — aswan collectors

```python
from datazimmer import DzAswan

class Lichess(DzAswan):
    name = "lichess"                  # the aswan depot
    cadence = "1h"                    # count + unit of CADENCE_UNITS; unset = only when named
    starters = {GetTournaments: ["https://lichess.org/api/tournament"]}

@pipeline.step(inputs=[Lichess], outputs=[tournaments])   # re-runs on each new depot run
def parse():
    tournaments.write(pl.DataFrame([e.content for e in Lichess().events(GetTournaments)]))
```

`dz collect` imports the `collectors` modules and runs every collector whose cadence has passed since its last attempt, into the aswan depot root (`ASWAN_DEPOT_ROOT`); with `ASWAN_REMOTE` set, it pulls the depot first and pushes it after. A failed run counts as an attempt, so a broken collector retries once per cadence. Call it from a timer (cron, systemd) as often as the shortest cadence needs.

A run that was interrupted before it was saved stays in the depot's current run. `dz collect --resume <names…>` (`DzAswan.resume()`) continues it, collecting the urls it left in progress, unvisited or failed to connect, and saves it as one run; a new `run()` would start over instead. Resume only a run that stopped: nothing locks a depot, so resuming one whose collection still runs puts two schedulers on one current run, and a run whose save went through but whose push failed is already saved.

## Configuration (`pyproject.toml`)

```toml
[tool.datazimmer]
name = "dogshow"
version = "0.1.0"
package = "src"
collectors = ["src.collection"]   # modules whose DzAswan classes `dz collect` runs

[tool.datazimmer.remote]
kind = "s3"                       # local | ssh | s3
url = "s3://bucket/datasets"

[tool.datazimmer.dependencies.elections]
source = "s3://bucket/datasets/electiondata"
version = "0.2.0"                 # omit for the latest
```

Credentials are the standard env vars (`AWS_ACCESS_KEY_ID`, `ZENODO_TOKEN`, …). Zenodo deposition is Python-only: `datazimmer.zenodo.ZenodoDeposit` creates a draft, uploads files and optionally publishes it.

## CLI

```bash
dz init <name>            # scaffold a new project
dz run [steps…]           # execute the pipeline or the named steps, skipping unchanged steps [--force] [--downstream] [--no-upstream]
dz collect [names…]       # run due collectors, or the named ones [--force] [--status] [--resume]
dz validate               # index uniqueness + foreign-key integrity; warns of an unfinished step's tables
dz sql [--constr URL]     # load all tables into a relational database; warns the same
dz draw [--out PATH]      # write a Mermaid ER diagram
dz publish                # upload tables + manifest to the remote; refused while a step producing them is unfinished
dz pull <source>          # download a published project into the cache
dz schema export          # JSON Schema per entity
dz schema codegen <src>   # Entity classes from a published manifest
```

`dz --help-all` prints every command's flags; `dz --complete <args…>` serves shell completion.

## The dogshow

[`dogshow/`](dogshow) is the canonical example and the cross-package end-to-end suite: aswan scrapes a locally served kennel federation into a depot, the pipeline parses it into a typed star schema, and the result is validated, materialized to SQL + an ER diagram, and published. It reads no external data.

```bash
cd dogshow && make test                                      # self-contained suite
docker compose -f dogshow/docker/compose.yaml up --build     # + the ssh backend, combined coverage of every package
```

## Ecosystem

| Library | Role |
| --- | --- |
| [shackleton](https://github.com/endremborza/shackleton) | Polars table storage |
| [aswan](https://github.com/endremborza/aswan) | Web data collection |
| [dirark](https://github.com/endremborza/dirark) | Content-addressed archival (aswan depot) |
| [atqo](https://github.com/endremborza/atqo) | Task queue orchestration (aswan workers) |
| [sqlmermaid](https://github.com/endremborza/sqlmermaid) | ER diagram generation |
| [protocli](https://github.com/endremborza/protocli) | The `dz` CLI dispatcher |

## License

See [LICENSE](LICENSE).
