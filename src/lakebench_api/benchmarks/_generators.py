"""Data generator descriptors (engine-independent) and generator option schemas.

A generator writes files (Parquet, or the generator's native text format) to a local or
mounted folder. It never talks to an engine; engines only meet the data afterwards.

Published scales: 1, 100, 1000 and 10000 for TPC-H, TPC-DS and dbOlympics. Their
generators accept other scales too (`BenchmarkDescriptor.generation_scales`); the
published list is what the service offers. ClickBench is one fixed dataset.

Describing never imports a generator module or runs a binary: the bundled tpcgen-cli is
found by path and its provenance file is read.
"""

from __future__ import annotations

import importlib.util
import json
import platform
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from ..config_schema import ConfigField, ConfigSchema
from ..descriptors import GeneratorDescriptor, GeneratorRequirements, GeneratorTool, PublishedScale

PUBLISHED_SCALES = (1, 100, 1000, 10000)

#: tpcgen-rs as pinned by native/tpcgen/*/provenance.json (a test keeps these in sync).
TPCGEN_SOURCE = "https://github.com/datafusion-contrib/tpcgen-rs"
TPCGEN_COMMIT = "2a9b8868aa1006aded4176abff45318a9e808ba4"
#: Wheels that bundle tpcgen-cli (hatch_build.py); every other platform gets the pure wheel.
TPCGEN_PLATFORMS = ("linux-aarch64", "linux-x86_64", "macos-arm64", "windows-x86_64")
#: (system, machine) -> native/tpcgen directory; equal to lakebench.datagen._tpcgen_cli's
#: PLATFORM_DIRECTORIES (a test checks), kept here so describing imports no generator code.
_TPCGEN_PLATFORM_DIRECTORIES = {
    ("windows", "amd64"): "windows-x86_64",
    ("windows", "x86_64"): "windows-x86_64",
    ("linux", "amd64"): "linux-x86_64",
    ("linux", "x86_64"): "linux-x86_64",
    ("linux", "aarch64"): "linux-aarch64",
    ("linux", "arm64"): "linux-aarch64",
    ("darwin", "arm64"): "macos-arm64",
}

_PARQUET_ONLY = ("parquet",)


def _ci(word: str) -> str:
    return "".join(f"[{c.upper()}{c.lower()}]" if c.isalpha() else c for c in word)


#: The generators' COMPRESSION_PATTERN, case-insensitive (they upper-case the codec first) and
#: in portable ECMA-262 syntax. A test checks both patterns agree.
COMPRESSION_SCHEMA_PATTERN = (
    "^(?:"
    + "|".join(
        (
            _ci("UNCOMPRESSED"),
            _ci("SNAPPY"),
            _ci("LZO"),
            _ci("LZ4"),
            _ci("LZ4_RAW"),
            _ci("GZIP") + r"(?:\([0-9]+\))?",
            _ci("BROTLI") + r"(?:\([0-9]+\))?",
            _ci("ZSTD") + r"\([0-9]+\)",
        )
    )
    + ")$"
)


def _positive_int(name: str, description: str, **kwargs) -> ConfigField:
    return ConfigField(name, "integer", minimum=1, description=description, **kwargs)


#: Generator table names (a test keeps these equal to the generators' GEN_TABLE_REGISTRY).
TPCH_TABLES = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")
TPCDS_TABLES = (
    "call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer", "customer_address",
    "customer_demographics", "date_dim", "household_demographics", "income_band", "inventory", "item",
    "promotion", "reason", "ship_mode", "store", "store_returns", "store_sales", "time_dim", "warehouse",
    "web_page", "web_returns", "web_sales", "web_site",
)  # fmt: skip


def _tpc_options(benchmark: str, tables: tuple[str, ...]) -> ConfigSchema:
    return ConfigSchema(
        schema_version=1,
        fields=(
            _positive_int(
                "target_row_group_size_mb",
                "Parquet only. Target on-disk row-group size in MB (generator default 128).",
            ),
            ConfigField(
                "compression",
                "string",
                pattern=COMPRESSION_SCHEMA_PATTERN,
                description="Parquet only. Parquet compression codec: UNCOMPRESSED, SNAPPY, LZO, LZ4, LZ4_RAW, "
                "GZIP[(n)], BROTLI[(n)] or ZSTD(n) (default 'ZSTD(1)').",
            ),
            ConfigField(
                "compression_factor",
                "number",
                minimum=1,
                description="Parquet only. Uncompressed-to-on-disk byte ratio used to size row groups; "
                "required for codecs without measured factors.",
            ),
            ConfigField(
                "table_list",
                "array",
                item_enum=tables,
                description=f"{benchmark} tables to generate (default: all {len(tables)}).",
            ),
            _positive_int("num_threads", "Generator worker threads (default: all CPU cores)."),
        ),
    )


@dataclass(frozen=True)
class GeneratorSpec:
    generator_id: str
    benchmark_id: str
    display_name: str
    kind: str
    generator_class_path: str
    output_formats: tuple[str, ...]
    default_output_format: str
    options: ConfigSchema
    option_formats: Mapping[str, tuple[str, ...]]
    published: bool  # whether PUBLISHED_SCALES apply
    bundled_tpcgen: bool = False
    external_executable: bool = False
    network: bool = False
    tool_name: str | None = None
    tool_source: str | None = None

    @property
    def options_schema_id(self) -> str:
        return f"urn:lakebench:generator:{self.generator_id}:options:v{self.options.schema_version}"


GENERATORS: dict[str, GeneratorSpec] = {
    spec.generator_id: spec
    for spec in (
        GeneratorSpec(
            generator_id="tpch_tpcgen",
            benchmark_id="tpch",
            display_name="TPC-H (tpcgen-cli)",
            kind="generated",
            generator_class_path="lakebench.datagen.tpch:TPCHDataGenerator",
            output_formats=("parquet", "native"),
            default_output_format="parquet",
            options=_tpc_options("TPC-H", TPCH_TABLES),
            option_formats={
                "target_row_group_size_mb": _PARQUET_ONLY,
                "compression": _PARQUET_ONLY,
                "compression_factor": _PARQUET_ONLY,
            },
            published=True,
            bundled_tpcgen=True,
            tool_name="tpcgen-cli",
            tool_source=TPCGEN_SOURCE,
        ),
        GeneratorSpec(
            generator_id="tpcds_tpcgen",
            benchmark_id="tpcds",
            display_name="TPC-DS (tpcgen-cli)",
            kind="generated",
            generator_class_path="lakebench.datagen.tpcds:TPCDSDataGenerator",
            output_formats=("parquet", "native"),
            default_output_format="parquet",
            options=_tpc_options("TPC-DS", TPCDS_TABLES),
            option_formats={
                "target_row_group_size_mb": _PARQUET_ONLY,
                "compression": _PARQUET_ONLY,
                "compression_factor": _PARQUET_ONLY,
                # tpcgen-cli `tpcds dat` has no thread option.
                "num_threads": _PARQUET_ONLY,
            },
            published=True,
            bundled_tpcgen=True,
            tool_name="tpcgen-cli",
            tool_source=TPCGEN_SOURCE,
        ),
        GeneratorSpec(
            generator_id="dbolympics",
            benchmark_id="dbolympics",
            display_name="dbOlympics (upstream generator)",
            kind="generated",
            generator_class_path="lakebench.datagen.dbolympics:DBOlympicsDataGenerator",
            output_formats=("parquet",),
            default_output_format="parquet",
            options=ConfigSchema(
                schema_version=1,
                fields=(
                    ConfigField(
                        "executable",
                        "string",
                        required=True,
                        min_length=1,
                        description="Path to the dbolympics binary built from the pinned upstream commit.",
                    ),
                    ConfigField(
                        "seed",
                        "integer",
                        default=42,
                        minimum=0,
                        maximum=2**64 - 1,
                        description="Generator seed; 42 matches the pinned reference answers.",
                    ),
                    _positive_int("num_threads", "Generator threads (default: the generator's own)."),
                ),
            ),
            option_formats={},
            published=True,
            external_executable=True,
            tool_name="dbolympics",
        ),
        GeneratorSpec(
            generator_id="clickbench_download",
            benchmark_id="clickbench",
            display_name="ClickBench (public dataset download)",
            kind="fixed_download",
            generator_class_path="lakebench.datagen.clickbench:ClickBenchDataGenerator",
            output_formats=("parquet",),
            default_output_format="parquet",
            options=ConfigSchema(
                schema_version=1,
                fields=(
                    ConfigField(
                        "partitioned_files",
                        "boolean",
                        default=True,
                        description="Download 100 Parquet parts (faster) instead of one large file.",
                    ),
                ),
            ),
            option_formats={},
            published=False,
            network=True,
            tool_name="ClickBench dataset",
            tool_source="https://datasets.clickhouse.com/hits_compatible/",
        ),
    )
}


def generator_specs_for(benchmark_id: str) -> tuple[GeneratorSpec, ...]:
    return tuple(spec for spec in GENERATORS.values() if spec.benchmark_id == benchmark_id)


def _tpcgen_provenance() -> dict[str, Any] | None:
    """The bundled tpcgen-cli provenance for this platform, found by path (no import, no hashing)."""
    spec = importlib.util.find_spec("lakebench.datagen")
    if spec is None or not spec.submodule_search_locations:
        return None
    datagen_dir = Path(next(iter(spec.submodule_search_locations)))
    candidates = [datagen_dir / "_bin" / "provenance.json"]
    directory = _TPCGEN_PLATFORM_DIRECTORIES.get((platform.system().lower(), platform.machine().lower()))
    if directory is not None:
        # Source checkouts keep the binaries under native/ (see TpcgenCli._source_tree_binary).
        candidates.append(datagen_dir.parents[2] / "native" / "tpcgen" / directory / "provenance.json")
    for path in candidates:
        binary = path.parent / ("tpcgen-cli.exe" if platform.system() == "Windows" else "tpcgen-cli")
        if path.is_file() and binary.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue  # an unreadable file here must not hide a valid one at the next location
    return None


def _published_scales(benchmark_id: str) -> tuple[PublishedScale, ...]:
    from lakebench.dataset.scale import ALLOW_FALLBACK, resolve_query_scale

    scales = []
    for scale in PUBLISHED_SCALES:
        resolution = resolve_query_scale(benchmark_id, scale, ALLOW_FALLBACK)
        query_scale = resolution.query_scale
        scales.append(
            PublishedScale(
                scale_factor=scale,
                query_scale=int(query_scale) if query_scale is not None else None,
                query_fallback=bool(resolution.fallback),
                reference_answers=resolution.reference_scale is not None,
            )
        )
    return tuple(scales)


def _upstream_commit(benchmark_id: str) -> str | None:
    if benchmark_id != "dbolympics":
        return None
    from lakebench.benchmarks.dbolympics._resources import source_manifest

    return source_manifest().get("upstream_commit")


def generator_descriptor(spec: GeneratorSpec) -> GeneratorDescriptor:
    tool = None
    bundled_here = False
    if spec.bundled_tpcgen:
        provenance = _tpcgen_provenance()
        bundled_here = provenance is not None
        tool = GeneratorTool(
            name=spec.tool_name or "tpcgen-cli",
            source=spec.tool_source or TPCGEN_SOURCE,
            # The bundled binary's own provenance wins: wheels can be built from another commit.
            source_revision=(provenance or {}).get("commit") or TPCGEN_COMMIT,
            version=(provenance or {}).get("cli_version"),
        )
    elif spec.tool_name:
        tool = GeneratorTool(
            name=spec.tool_name,
            source=spec.tool_source or _dbolympics_repository(),
            source_revision=_upstream_commit(spec.benchmark_id),
        )
    return GeneratorDescriptor(
        generator_id=spec.generator_id,
        display_name=spec.display_name,
        kind=spec.kind,  # type: ignore[arg-type]
        generator_class_path=spec.generator_class_path,
        published_scales=_published_scales(spec.benchmark_id) if spec.published else (),
        output_formats=spec.output_formats,
        default_output_format=spec.default_output_format,
        target="local_or_mounted_path",
        options_schema=spec.options.to_json_schema(spec.options_schema_id),
        option_formats={name: tuple(formats) for name, formats in sorted(spec.option_formats.items())},
        requirements=GeneratorRequirements(
            bundled_platforms=TPCGEN_PLATFORMS if spec.bundled_tpcgen else (),
            bundled_here=bundled_here,
            external_executable=spec.external_executable,
            network=spec.network,
        ),
        tool=tool,
    )


def _dbolympics_repository() -> str:
    from lakebench.benchmarks.dbolympics._resources import source_manifest

    return source_manifest()["upstream_repository"]


def generator_descriptors(benchmark_id: str) -> tuple[GeneratorDescriptor, ...]:
    return tuple(generator_descriptor(spec) for spec in generator_specs_for(benchmark_id))
