"""Loader descriptors and option schemas (ADR-0004). Describing never imports the writer."""

from __future__ import annotations

import importlib.util
from dataclasses import dataclass
from typing import Any, Mapping

from .config_schema import ConfigField, ConfigSchema
from .descriptors import LoaderBenchmarkSupport, LoaderDescriptor

#: The writer versions this build pins (pyproject `delta` and `iceberg` extras).
DELTALAKE_PIN = "1.6.2"
PYICEBERG_PIN = "0.12.0"
#: Benchmarks with built-in table sources (`lakebench.loaders.sources`).
LOADABLE_BENCHMARKS = ("clickbench", "dbolympics", "tpcds", "tpch")
CLICKBENCH_TRANSFORMS = (
    "binary text columns -> UTF-8 string (invalid sequences -> U+FFFD, counted)",
    "EventDate: integer days since epoch -> date",
    "EventTime, ClientEventTime, LocalEventTime: integer seconds since epoch -> timestamp(us, UTC)",
)

DELTA_OPTIONS = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField(
            "mode",
            "string",
            enum=("error", "overwrite"),
            default="error",
            description="'error' refuses an existing table; 'overwrite' replaces it.",
        ),
        ConfigField("target_file_size", "integer", minimum=1, description="Target data file size in bytes."),
        ConfigField(
            "compression",
            "string",
            enum=("UNCOMPRESSED", "SNAPPY", "GZIP", "BROTLI", "LZ4", "ZSTD", "LZ4_RAW"),
            default="ZSTD",
            description="Parquet compression codec of the data files.",
        ),
        ConfigField(
            "compression_level",
            "integer",
            minimum=0,
            maximum=22,
            description="Codec level: ZSTD 1-22, GZIP 0-9, BROTLI 0-11; other codecs take no level.",
        ),
        ConfigField("max_row_group_size", "integer", minimum=1, description="Maximum rows per Parquet row group."),
        ConfigField(
            "partition_by",
            "object",
            value_types=("array",),
            description='Partition columns per table, e.g. {"orders": ["o_orderdate"]}.',
        ),
        ConfigField(
            "configuration",
            "object",
            value_types=("string",),
            description='Delta table properties, e.g. {"delta.appendOnly": "true"}.',
        ),
        ConfigField(
            "batch_rows",
            "integer",
            minimum=1,
            description="Rows per streamed batch (memory use), default 65536.",
        ),
    ),
)


ICEBERG_OPTIONS = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField(
            "mode",
            "string",
            enum=("error", "overwrite"),
            default="error",
            description="'error' refuses an existing table; 'overwrite' deletes the table folder and rewrites it.",
        ),
        ConfigField(
            "target_file_size",
            "integer",
            minimum=1,
            description="Bytes per data file before a new file starts (default 512 MiB).",
        ),
        ConfigField(
            "compression",
            "string",
            enum=("UNCOMPRESSED", "SNAPPY", "GZIP", "BROTLI", "LZ4", "ZSTD"),
            default="ZSTD",
            description="Parquet compression codec of the data files.",
        ),
        ConfigField(
            "compression_level",
            "integer",
            minimum=0,
            maximum=22,
            description="Codec level: ZSTD 1-22, GZIP 0-9, BROTLI 0-11; other codecs take no level.",
        ),
        ConfigField("max_row_group_size", "integer", minimum=1, description="Maximum rows per Parquet row group."),
        ConfigField("format_version", "integer", enum=(1, 2), default=2, description="Iceberg table format version."),
        ConfigField(
            "properties",
            "object",
            value_types=("string",),
            description='Iceberg table properties, e.g. {"read.split.target-size": "134217728"}.',
        ),
        ConfigField(
            "batch_rows",
            "integer",
            minimum=1,
            description="Rows per streamed batch (memory use), default 65536.",
        ),
    ),
)


@dataclass(frozen=True)
class LoaderSpec:
    loader_id: str
    display_name: str
    output_format: str
    options: ConfigSchema
    install_extra: str
    required_modules: tuple[str, ...]
    writer: str
    writer_pin: str

    @property
    def options_schema_id(self) -> str:
        return f"urn:lakebench:loader:{self.loader_id}:options:v{self.options.schema_version}"


LOADERS: dict[str, LoaderSpec] = {
    "delta_rs": LoaderSpec(
        loader_id="delta_rs",
        display_name="Delta Lake (delta-rs)",
        output_format="delta",
        options=DELTA_OPTIONS,
        install_extra="delta",
        required_modules=("deltalake", "pyarrow"),
        writer="deltalake",
        writer_pin=DELTALAKE_PIN,
    ),
    "pyiceberg": LoaderSpec(
        loader_id="pyiceberg",
        display_name="Apache Iceberg (pyiceberg)",
        output_format="iceberg",
        options=ICEBERG_OPTIONS,
        install_extra="iceberg",
        # The throwaway write catalog is pyiceberg's SQLite catalog (sqlalchemy).
        required_modules=("pyiceberg", "pyarrow", "sqlalchemy"),
        writer="pyiceberg",
        writer_pin=PYICEBERG_PIN,
    ),
}


def _installed(modules: tuple[str, ...]) -> bool:
    return all(importlib.util.find_spec(name) is not None for name in modules)


def loader_descriptor(spec: LoaderSpec) -> LoaderDescriptor:
    return LoaderDescriptor(
        loader_id=spec.loader_id,
        display_name=spec.display_name,
        output_format=spec.output_format,
        input_formats=("parquet",),
        storage_schemes=("file", "s3"),
        options_schema=spec.options.to_json_schema(spec.options_schema_id),
        benchmarks=tuple(
            LoaderBenchmarkSupport(
                benchmark_id=benchmark_id,
                transforms=CLICKBENCH_TRANSFORMS if benchmark_id == "clickbench" else (),
            )
            for benchmark_id in LOADABLE_BENCHMARKS
        ),
        install_extra=spec.install_extra,
        installed=_installed(spec.required_modules),
        writer=spec.writer,
        writer_version=spec.writer_pin,
    )


def describe_loader_specs() -> list[LoaderDescriptor]:
    return [loader_descriptor(spec) for _, spec in sorted(LOADERS.items())]


def validate_options(loader_id: str, options: Mapping[str, Any]) -> None:
    from .config_schema import ConfigError, ConfigIssue

    spec = LOADERS.get(loader_id)
    if spec is None:
        raise KeyError(f"Unknown loader '{loader_id}'. Known: {', '.join(sorted(LOADERS))}.")
    spec.options.validate(options, engine_id=loader_id, schema_id=spec.options_schema_id, kind="loader")
    if spec.output_format == "iceberg":
        from lakebench.loaders.iceberg import check_compression_level
    else:
        from lakebench.loaders.delta import check_compression_level

    partition_by = options.get("partition_by") or {}
    issues = []
    problem = check_compression_level(options.get("compression", "ZSTD"), options.get("compression_level"))
    if problem:
        issues.append(ConfigIssue("compression_level", problem.split(": ", 1)[-1]))
    for table, columns in partition_by.items():
        if not columns or not all(isinstance(column, str) and column for column in columns):
            issues.append(ConfigIssue(f"partition_by.{table}", "must be a non-empty list of column names"))
    if issues:
        raise ConfigError(loader_id, tuple(issues), kind="loader")
