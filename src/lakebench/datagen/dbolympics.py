"""External pinned dbOlympics generator and streaming Delta preparation."""

import hashlib
import json
import os
import posixpath
import subprocess
from pathlib import Path

from ..benchmarks.dbolympics._resources import source_manifest, source_schema

PERIODS = ("2024-and-earlier", "2025-Q1", "2025-Q2", "2025-Q3", "2025-Q4")


class DBOlympicsDataGenerator:
    """Invoke a user-built upstream generator; files remain independent of engines.

    Build ``dbolympics`` from the commit in ``source_manifest()`` before use.
    ``executable`` is a local path to that binary, not ``dbo-bench``. Generation
    requires a new/empty local or mounted output directory. Seed 42 is the
    reference-data seed. The binary checksum is recorded, but a binary's source
    revision cannot be inferred from its version string.
    """

    def __init__(self, executable: str, scale_factor: int, target_folder_uri: str, seed: int = 42, num_threads=None):
        self.executable = Path(executable).expanduser().resolve()
        if not self.executable.is_file():
            raise FileNotFoundError(f"dbOlympics generator not found: {self.executable}")
        if isinstance(scale_factor, bool) or not isinstance(scale_factor, int) or scale_factor <= 0:
            raise ValueError("scale_factor must be a positive integer.")
        if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed < 2**64:
            raise ValueError("seed must be an unsigned 64-bit integer.")
        if num_threads is not None and (
            isinstance(num_threads, bool) or not isinstance(num_threads, int) or num_threads <= 0
        ):
            raise ValueError("num_threads must be a positive integer.")
        target_folder_uri = os.fspath(target_folder_uri)
        if "://" in target_folder_uri:
            raise ValueError("The upstream generator writes to a local or mounted filesystem path.")
        self.scale_factor = scale_factor
        self.target_folder_uri = Path(target_folder_uri).expanduser().resolve()
        self.seed = seed
        self.num_threads = num_threads

    def run(self):
        if self.target_folder_uri.exists() and (
            not self.target_folder_uri.is_dir() or any(self.target_folder_uri.iterdir())
        ):
            raise FileExistsError("Use a new or empty output directory for dbOlympics generation.")
        command = [
            str(self.executable),
            "generate",
            "--sf",
            str(self.scale_factor),
            "--seed",
            str(self.seed),
            "--out",
            str(self.target_folder_uri),
        ]
        if self.num_threads is not None:
            command += ["--threads", str(self.num_threads)]
        subprocess.run(command, check=True)
        manifest = {
            "expected_source_commit": source_manifest()["upstream_commit"],
            "generator_sha256": hashlib.sha256(self.executable.read_bytes()).hexdigest(),
            "scale_factor": self.scale_factor,
            "seed": self.seed,
            "snapshot": "through-2025-Q4",
            "command": command,
        }
        (self.target_folder_uri / "lakebench_generation.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        return manifest

    def dataset_manifest(self, include_row_counts: bool = True):
        """
        Maps ``lakebench_generation.json`` written by `run()` to a `lakebench.dataset.DatasetManifest`.

        Read-only: lists the period files present and reads Parquet footer row counts
        when ``include_row_counts``.
        """
        from ..dataset.manifest import manifest_from_dbolympics_generation

        generation = self.target_folder_uri / "lakebench_generation.json"
        if not generation.is_file():
            raise FileNotFoundError(f"{generation} does not exist; run() the generator first.")
        return manifest_from_dbolympics_generation(
            json.loads(generation.read_text(encoding="utf-8")),
            str(self.target_folder_uri),
            include_row_counts=include_row_counts,
        )


def _arrow_type(kind):
    import pyarrow as pa

    name = kind["name"]
    if name == "decimal":
        return pa.decimal128(kind["precision"], kind["scale"])
    if name == "array":
        return pa.list_(_arrow_type(kind["element"]))
    return {
        "bigint": pa.int64(),
        "integer": pa.int32(),
        "smallint": pa.int16(),
        "boolean": pa.bool_(),
        "varchar": pa.string(),
        "uuid": pa.string(),
        "json": pa.string(),
        "date": pa.date32(),
        "timestamp": pa.timestamp("us"),
    }[name]


def prepare_delta_tables(
    input_folder_uri: str, target_folder_uri: str, table_list=None, storage_options=None, overwrite=False
):
    """Combine all five periods of each table into one Delta table, without catalog registration.

    Parquet inputs must be local or mounted; Delta targets may be local paths or
    object-store URIs accepted by delta-rs. Every period file and column/type is
    checked before any writes begin. Writes stream in batches. By default an
    existing Delta table raises instead of being replaced.
    """
    import pyarrow as pa
    import pyarrow.dataset as ds

    from ..engines.delta_rs import DeltaRs

    root = Path(input_folder_uri)
    registry = {table["name"]: table for table in source_schema()["tables"]}
    names = list(registry) if table_list is None else list(table_list)
    if not names or len(names) != len(set(names)) or set(names) - set(registry):
        raise ValueError("table_list must contain unique canonical dbOlympics table names.")
    datasets = {}
    for name in names:
        paths = [root / name / f"{period}.parquet" for period in PERIODS]
        missing = [str(path) for path in paths if not path.is_file()]
        if missing:
            raise FileNotFoundError(f"Incomplete 2025-Q4 snapshot for {name}: {missing}")
        table = registry[name]
        expected = pa.schema(
            [
                pa.field(column["name"], _arrow_type(column["type"]), nullable=column["nullable"])
                for column in table["columns"]
            ]
        )
        # Inspect each fragment: dataset() alone takes the first file's schema.
        for path in paths:
            observed = ds.dataset(str(path), format="parquet").schema
            if not observed.equals(expected, check_metadata=False):
                raise ValueError(f"Parquet schema does not match the canonical dbOlympics schema: {path}")
        datasets[name] = ds.dataset([str(path) for path in paths], format="parquet", schema=expected)
    writer = DeltaRs()
    report = {
        "upstream_commit": source_manifest()["upstream_commit"],
        "snapshot": "through-2025-Q4",
        "catalog_registration_required": True,
        "tables": [],
    }
    generation = root / "lakebench_generation.json"
    if generation.is_file():
        report["generation"] = json.loads(generation.read_text(encoding="utf-8"))
    for name, dataset in datasets.items():
        uri = posixpath.join(target_folder_uri.rstrip("/"), name)
        writer.write_deltalake(
            table_or_uri=uri,
            data=dataset.scanner(batch_size=65536).to_reader(),
            mode="overwrite" if overwrite else "error",
            storage_options=storage_options or {},
        )
        report["tables"].append({"name": name, "uri": uri, "rows": dataset.count_rows()})
    return report
