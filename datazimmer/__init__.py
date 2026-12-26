"""Scientific data pipeline orchestrator.

Define typed entity schemas, build reproducible polars pipelines, validate
foreign-key integrity, and publish versioned datasets to a remote.
"""

from .aswan_integration import CollectError, Depot, DzAswan
from .config import Config, ConfigError, Dependency, RemoteConfig
from .pipeline import Pipeline, PipelineError, Step, UnfinishedStepError
from .remote import (
    Manifest,
    fetch_manifest,
    load,
    load_dependency,
    publish,
    pull,
    schema_codegen,
)
from .schema import (
    Col,
    ColumnInfo,
    ColumnName,
    Entity,
    ForeignKey,
    Index,
    SchemaError,
    entity_metadata,
    get_columns,
    get_foreign_keys,
    get_index_columns,
    get_polars_schema,
    get_property_columns,
    to_json_schema,
)
from .sql import build_metadata, draw, to_sql
from .table import Table
from .validate import ValidationError, validate

__version__ = "1.0.0"

__all__ = [
    "Col",
    "CollectError",
    "ColumnInfo",
    "ColumnName",
    "Config",
    "ConfigError",
    "Dependency",
    "Depot",
    "DzAswan",
    "Entity",
    "ForeignKey",
    "Index",
    "Manifest",
    "Pipeline",
    "PipelineError",
    "RemoteConfig",
    "SchemaError",
    "Step",
    "Table",
    "UnfinishedStepError",
    "ValidationError",
    "build_metadata",
    "draw",
    "entity_metadata",
    "fetch_manifest",
    "get_columns",
    "get_foreign_keys",
    "get_index_columns",
    "get_polars_schema",
    "get_property_columns",
    "load",
    "load_dependency",
    "publish",
    "pull",
    "schema_codegen",
    "to_json_schema",
    "to_sql",
    "validate",
]
