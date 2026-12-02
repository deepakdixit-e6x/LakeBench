"""Custom query sets (``lakebench.query_set/1``): upload format, validation and rendering.

A query set is a folder or zip (or the same content as a mapping)::

    manifest.json
    queries/<id>.sql
    overrides/<engine_id>/<id>.sql      optional, per-engine replacements

``manifest.json``::

    {"schema": "lakebench.query_set/1", "benchmark_id": "tpcds", "name": "acme-pov",
     "version": "1", "description": "...", "dialect": "spark",
     "queries": [{"id": "top_stores", "file": "queries/top_stores.sql", "title": "...",
                  "dialect": "trino"}]}

The inline form puts ``"sql"`` (and optionally ``"overrides": {engine_id: sql}``) on each
query instead of ``"file"``. ``dialect`` is any SQLGlot read dialect (``ansi`` is accepted as
SQLGlot's generic dialect). The ``queries`` order is the run order.

Rendering follows the built-in path: parse in the declared dialect, apply the benchmark's
shared (``"*"``) rewrite rules and the target engine's shared rules, then translate to the
engine's SQLGlot dialect with table qualification. Constructs SQLGlot cannot translate
raise instead of producing SQL known to be wrong. Override files are sent exactly as written
(the engine's own SQL, table names as that engine resolves them); results mark them ``override``. dbOlympics sets render
through the dbOlympics renderer (its e6data rewrites included).
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import posixpath
import re
import zipfile
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Optional

QUERY_SET_FORMAT = "lakebench.query_set/1"
VALIDATION_FORMAT = "lakebench.query_set_validation/1"
MANIFEST_FILE = "manifest.json"
MAX_QUERIES = 500
MAX_FILE_BYTES = 1024 * 1024
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
QUERY_ID = re.compile(r"^[a-z0-9_]{1,64}$")
BENCHMARKS = ("tpch", "tpcds", "clickbench", "dbolympics")

#: Published JSON Schema of manifest.json (draft 2020-12).
MANIFEST_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "urn:lakebench:query_set:manifest:v1",
    "type": "object",
    "additionalProperties": False,
    "required": ["schema", "benchmark_id", "name", "dialect", "queries"],
    "properties": {
        "schema": {"const": QUERY_SET_FORMAT},
        "benchmark_id": {"enum": list(BENCHMARKS)},
        "name": {"type": "string", "minLength": 1, "maxLength": 128},
        "version": {"type": "string", "maxLength": 64},
        "description": {"type": "string", "maxLength": 4096},
        "dialect": {"type": "string", "minLength": 1, "description": "SQLGlot read dialect of the queries."},
        "queries": {
            "type": "array",
            "minItems": 1,
            "maxItems": MAX_QUERIES,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["id"],
                "properties": {
                    "id": {"type": "string", "pattern": QUERY_ID.pattern},
                    "title": {"type": "string", "maxLength": 256},
                    "file": {"type": "string", "minLength": 1},
                    "sql": {"type": "string", "minLength": 1},
                    "dialect": {"type": "string", "minLength": 1},
                    "overrides": {"type": "object", "additionalProperties": {"type": "string", "minLength": 1}},
                },
                "oneOf": [{"required": ["file"]}, {"required": ["sql"]}],
            },
        },
    },
}


class QuerySetError(ValueError):
    """The query set cannot be loaded; ``problems`` lists every problem found."""

    def __init__(self, problems: list[str]):
        self.problems = list(problems)
        super().__init__("Invalid query set:\n" + "\n".join(f"- {p}" for p in self.problems))


@dataclass(frozen=True)
class CustomQuery:
    query_id: str
    sql: str
    dialect: str
    title: Optional[str] = None
    file: Optional[str] = None
    #: engine_id -> SQL in that engine's dialect, used instead of rendering ``sql``.
    overrides: Mapping[str, str] = field(default_factory=dict)

    @property
    def source_sha256(self) -> str:
        return hashlib.sha256(self.sql.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class QuerySet:
    benchmark_id: str
    name: str
    dialect: str
    queries: tuple[CustomQuery, ...]
    version: Optional[str] = None
    description: Optional[str] = None
    #: sha256 over the canonical manifest and every query/override text: the set's identity.
    query_set_id: str = ""

    def identity(self) -> dict[str, Any]:
        return {
            "query_set_id": self.query_set_id,
            "name": self.name,
            "version": self.version,
            "benchmark_id": self.benchmark_id,
            "dialect": self.dialect,
            "query_count": len(self.queries),
        }


# loading --------------------------------------------------------------------------------


def _sqlglot_dialect(name: str) -> Optional[str]:
    """The SQLGlot dialect key for ``name`` (``ansi`` -> generic), or None when unknown."""
    import sqlglot

    key = "" if name.lower() in ("ansi", "sql") else name.lower()
    try:
        sqlglot.Dialect.get_or_raise(key)
    except Exception:
        return None
    return key


def _files_from_source(source: Any) -> dict[str, bytes]:
    """Relative path -> bytes, from a folder, a zip path, zip bytes or a {path: content} mapping."""
    if isinstance(source, Mapping):
        return {str(k): (v.encode("utf-8") if isinstance(v, str) else bytes(v)) for k, v in source.items()}
    try:
        return _read_source(source)
    except QuerySetError:
        raise
    except (zipfile.BadZipFile, OSError, RuntimeError, ValueError) as error:
        raise QuerySetError([f"cannot read the query set: {type(error).__name__}: {error}"]) from error


def _read_source(source: Any) -> dict[str, bytes]:
    if isinstance(source, (bytes, bytearray)):
        return _read_zip(io.BytesIO(bytes(source)))
    path = os.fspath(source)
    if os.path.isdir(path):
        files = {}
        for directory, _, names in os.walk(path):
            for name in names:
                full = os.path.join(directory, name)
                relative = os.path.relpath(full, path).replace(os.sep, "/")
                if any(part.startswith(".") for part in relative.split("/")):
                    continue
                if os.path.getsize(full) > MAX_FILE_BYTES:
                    raise QuerySetError([f"{relative}: larger than {MAX_FILE_BYTES} bytes"])
                with open(full, "rb") as handle:
                    files[relative] = handle.read()
        return files
    if os.path.isfile(path) and zipfile.is_zipfile(path):
        with open(path, "rb") as handle:
            return _read_zip(handle)
    raise QuerySetError([f"{path}: not a folder or zip file"])


def _read_zip(handle) -> dict[str, bytes]:
    files = {}
    total = 0
    with zipfile.ZipFile(handle) as archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            name = info.filename.replace("\\", "/")
            if name.startswith("/") or ".." in name.split("/"):
                raise QuerySetError([f"{name}: unsafe path in archive"])
            if any(part.startswith(".") or part == "__MACOSX" for part in name.split("/")):
                continue
            if info.file_size > MAX_FILE_BYTES:
                raise QuerySetError([f"{name}: larger than {MAX_FILE_BYTES} bytes"])
            total += info.file_size
            if total > MAX_ARCHIVE_BYTES:
                raise QuerySetError([f"archive larger than {MAX_ARCHIVE_BYTES} bytes uncompressed"])
            files[name] = archive.read(info)
    # A zip of the folder itself: strip a single top-level directory.
    if MANIFEST_FILE not in files:
        tops = {name.split("/", 1)[0] for name in files if "/" in name}
        if len(tops) == 1 and f"{next(iter(tops))}/{MANIFEST_FILE}" in files:
            prefix = next(iter(tops)) + "/"
            files = {name[len(prefix) :]: data for name, data in files.items() if name.startswith(prefix)}
    return files


def _decode(name: str, data: bytes, problems: list[str]) -> Optional[str]:
    if len(data) > MAX_FILE_BYTES:
        problems.append(f"{name}: larger than {MAX_FILE_BYTES} bytes")
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        problems.append(f"{name}: not UTF-8")
        return None


def _manifest_problems(manifest: Any) -> list[str]:
    try:
        import jsonschema
    except ImportError:
        return ["manifest validation needs jsonschema (pip install lakebench[api])"]
    validator = jsonschema.Draft202012Validator(MANIFEST_SCHEMA)
    problems = []
    for error in sorted(validator.iter_errors(manifest), key=lambda e: list(e.absolute_path)):
        where = "/".join(str(part) for part in error.absolute_path) or "manifest"
        problems.append(f"manifest.json {where}: {error.message}")
    return problems


def load_query_set(source: Any) -> QuerySet:
    """Loads a query set from a folder, zip (path or bytes), file mapping or inline manifest mapping.

    Raises `QuerySetError` listing every structural problem (manifest, files, ids, dialects).
    SQL is not parsed here; `validate_query_set` does that.
    """
    from lakebench_api.registry import get_benchmark_spec, load_object

    problems: list[str] = []
    files: dict[str, bytes] = {}
    if isinstance(source, Mapping) and "schema" in source and MANIFEST_FILE not in source:
        manifest = dict(source)
    else:
        files = _files_from_source(source)
        if MANIFEST_FILE not in files:
            raise QuerySetError([f"{MANIFEST_FILE} is missing"])
        text = _decode(MANIFEST_FILE, files[MANIFEST_FILE], problems)
        try:
            manifest = json.loads(text) if text is not None else None
        except ValueError as error:
            raise QuerySetError([f"{MANIFEST_FILE}: invalid JSON ({error})"]) from error
        if manifest is None:
            raise QuerySetError(problems)
    problems.extend(_manifest_problems(manifest))
    if problems:
        raise QuerySetError(problems)

    benchmark_id = manifest["benchmark_id"]
    builtin = set(load_object(get_benchmark_spec(benchmark_id).benchmark_class_path).QUERY_REGISTRY)
    default_dialect = manifest["dialect"]
    if _sqlglot_dialect(default_dialect) is None:
        problems.append(f"manifest.json dialect: unknown SQLGlot dialect {default_dialect!r}")
    queries = []
    seen = set()
    for index, entry in enumerate(manifest["queries"]):
        query_id = entry["id"]
        where = f"queries[{index}] ({query_id})"
        if query_id in seen:
            problems.append(f"{where}: duplicate id")
            continue
        seen.add(query_id)
        if query_id in builtin:
            problems.append(f"{where}: id is a built-in {benchmark_id} query id; choose another")
        dialect = entry.get("dialect", default_dialect)
        if "dialect" in entry and _sqlglot_dialect(dialect) is None:
            problems.append(f"{where}: unknown SQLGlot dialect {dialect!r}")
        sql = entry.get("sql")
        if "file" in entry:
            name = posixpath.normpath(entry["file"])
            if name.startswith(("../", "/")) or name == "..":
                problems.append(f"{where}: file {entry['file']} is outside the query set")
                continue
            if name not in files:
                problems.append(f"{where}: file {entry['file']} is missing")
                continue
            sql = _decode(name, files[name], problems)
        if sql is None:
            continue
        if not sql.strip():
            problems.append(f"{where}: SQL is empty")
            continue
        overrides = dict(entry.get("overrides") or {})
        prefix = "overrides/"
        for name, data in files.items():
            parts = name.split("/")
            if name.startswith(prefix) and len(parts) == 3 and parts[2] == f"{query_id}.sql":
                text = _decode(name, data, problems)
                if text is not None:
                    overrides[parts[1]] = text
        queries.append(
            CustomQuery(
                query_id=query_id,
                sql=sql,
                dialect=dialect,
                title=entry.get("title"),
                file=entry.get("file"),
                overrides=overrides,
            )
        )
    known_ids = {q["id"] for q in manifest["queries"]}
    for name in files:
        parts = name.split("/")
        if name.startswith("overrides/") and (len(parts) != 3 or not parts[2].endswith(".sql")):
            problems.append(f"{name}: overrides must be overrides/<engine_id>/<query_id>.sql")
        elif name.startswith("overrides/") and parts[2][: -len(".sql")] not in known_ids:
            problems.append(f"{name}: no query with id {parts[2][: -len('.sql')]!r}")
    if problems:
        raise QuerySetError(problems)
    digest = hashlib.sha256()
    canonical = {k: v for k, v in manifest.items() if k != "queries"}
    digest.update(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    for query in queries:
        digest.update(f"\0{query.query_id}\0{query.dialect}\0{query.sql}".encode("utf-8"))
        for engine_id in sorted(query.overrides):
            digest.update(f"\0{engine_id}\0{query.overrides[engine_id]}".encode("utf-8"))
    return QuerySet(
        benchmark_id=benchmark_id,
        name=manifest["name"],
        dialect=default_dialect,
        queries=tuple(queries),
        version=manifest.get("version"),
        description=manifest.get("description"),
        query_set_id=digest.hexdigest(),
    )


# schema ---------------------------------------------------------------------------------


def benchmark_schema(benchmark_id: str) -> dict[str, dict[str, str]]:
    """``{table: {column: type}}`` of the benchmark's canonical schema (lower-case names)."""
    import importlib.resources

    from lakebench.benchmarks._load_and_query._query_normalizers import load_query_schema
    from lakebench_api.registry import get_benchmark_spec, load_object

    if benchmark_id == "dbolympics":
        from lakebench.dataset._resources import dbolympics_schema

        return {
            table["name"].lower(): {column["name"].lower(): column["type"]["name"] for column in table["columns"]}
            for table in dbolympics_schema()["tables"]
        }
    cls = load_object(get_benchmark_spec(benchmark_id).benchmark_class_path)
    ddl_file = getattr(cls, "DDL_VARIANT_REGISTRY", {}).get("simple", cls.DDL_FILE_NAME)
    package = f"lakebench.benchmarks.{benchmark_id}.resources.ddl.canonical"
    ddl = importlib.resources.files(package).joinpath(ddl_file).read_text("utf-8")
    schema = load_query_schema(ddl)
    return {table.lower(): {col.lower(): kind for col, kind in columns.items()} for table, columns in schema.items()}


# checking and rendering -----------------------------------------------------------------


_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


def _clean(error: BaseException) -> str:
    """One-line error text without SQLGlot's terminal highlighting."""
    return " ".join(_ANSI_ESCAPE.sub("", str(error)).split())


def _parse(sql: str, dialect_key: str):
    import sqlglot
    from sqlglot import exp

    statements = [s for s in sqlglot.parse(sql, read=dialect_key) if s is not None and not isinstance(s, exp.Semicolon)]
    if len(statements) != 1:
        raise ValueError(f"expected exactly one statement, found {len(statements)}")
    statement = statements[0]
    if not isinstance(statement, exp.Query):
        raise ValueError(f"only read-only SELECT/WITH queries are allowed, not {statement.key.upper()}")
    return statement


def _schema_problems(tree, dialect_key: str, schema: Mapping[str, Mapping[str, str]]) -> dict[str, list[str]]:
    from sqlglot import exp
    from sqlglot.optimizer.qualify import qualify

    ctes = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    tables = sorted(
        {t.name.lower() for t in tree.find_all(exp.Table) if t.name and t.name.lower() not in ctes} - set(schema)
    )
    qualified = sorted(
        {t.sql() for t in tree.find_all(exp.Table) if t.args.get("db") is not None or t.args.get("catalog") is not None}
    )
    problems: dict[str, list[str]] = {}
    if tables:
        problems["unknown_tables"] = tables
    if qualified:
        problems["qualified_tables"] = qualified
    if not tables:
        try:
            qualify(
                tree.copy(),
                schema={t: dict(c) for t, c in schema.items()},
                dialect=dialect_key,
                validate_qualify_columns=True,
                infer_schema=False,
                quote_identifiers=False,
            )
        except Exception as error:  # sqlglot OptimizeError: unresolved column
            problems["unknown_columns"] = [str(error).split(". Line")[0]]
    return problems


def _engine_classes(engine_ids: Iterable[str], *, require_dependencies: bool = False) -> dict[str, Any]:
    """``{engine_id: (spec, class)}``. With ``require_dependencies``, a missing SDK raises
    `MissingDependenciesError` (naming the extra) before the class is imported."""
    from .queries import QueryError
    from .registry import get_engine_spec, load_object

    classes = {}
    for engine_id in engine_ids:
        try:
            spec = get_engine_spec(engine_id)
        except KeyError as error:
            raise QueryError(str(error)) from error
        if require_dependencies:
            from . import _verify_spec_dependencies

            _verify_spec_dependencies(spec)
        classes[engine_id] = (spec, load_object(spec.engine_class_path))
    return classes


def render_custom_query(
    query_set: QuerySet,
    query: CustomQuery,
    engine_id: str,
    engine_spec,
    engine_class,
    *,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
) -> tuple[str, tuple[str, ...], bool]:
    """``(rendered_sql, applied_rules, is_override)`` for one engine; raises on any problem."""
    from sqlglot import ErrorLevel
    from sqlglot.optimizer.qualify_tables import qualify_tables

    from lakebench_api.registry import get_benchmark_spec, load_object

    target = engine_class.SQLGLOT_DIALECT
    override = query.overrides.get(engine_id)
    if override is not None:
        # Sent exactly as written: overrides exist for SQL that translation cannot express.
        return override, ("override",), True
    source_key = _sqlglot_dialect(query.dialect)
    tree = _parse(query.sql, source_key)
    benchmark_class = load_object(get_benchmark_spec(query_set.benchmark_id).benchmark_class_path)
    if query_set.benchmark_id == "dbolympics":
        from lakebench.benchmarks.dbolympics._render import render_query

        postgres_sql = tree.sql("postgres", unsupported_level=ErrorLevel.RAISE)
        return render_query(postgres_sql, engine_class, schema=schema, catalog=catalog), ("dbolympics_renderer",), False
    from lakebench.benchmarks._load_and_query._query_normalizers import apply_query_normalizers

    applied: list[str] = []
    normalized = apply_query_normalizers(
        expression=tree,
        query_name=query.query_id,
        schema=benchmark_schema(query_set.benchmark_id),
        dialect=source_key,
        query_normalizers=getattr(benchmark_class, "QUERY_NORMALIZERS", {}) or {},
        engine_type=engine_class,
        engine_normalizers=getattr(benchmark_class, "ENGINE_QUERY_NORMALIZERS", {}) or {},
        applied_rules=applied,
        target_dialect=target,
    )
    qualified = qualify_tables(normalized, catalog=catalog, db=schema, dialect=source_key)
    rendered = qualified.sql(target, normalize=False, pretty=True, unsupported_level=ErrorLevel.RAISE)
    return rendered, tuple(applied), False


def _check_engine_pair(
    query_set: QuerySet, engine_id: str, engine_spec, engine_class, catalog, schema
) -> Optional[str]:
    from lakebench_api.registry import get_benchmark_spec, load_object

    from .queries import _CLEARS_CATALOG

    benchmark_class = load_object(get_benchmark_spec(query_set.benchmark_id).benchmark_class_path)
    registered = tuple(getattr(benchmark_class, "BENCHMARK_IMPL_REGISTRY", {}) or ())
    if registered and not issubclass(engine_class, registered):
        return f"{query_set.benchmark_id} does not run on {engine_id}"
    if engine_spec.mode == "embedded" and (catalog or schema):
        return f"{engine_id} reads tables by path; it takes no catalog or schema"
    if engine_id in _CLEARS_CATALOG and catalog:
        return f"{engine_id} takes a schema (database) but no catalog"
    return None


def validate_query_set(
    source: Any,
    *,
    benchmark_id: Optional[str] = None,
    engines: Iterable[str] = (),
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
) -> dict[str, Any]:
    """Validates a query set and renders it for ``engines``; returns ``lakebench.query_set_validation/1``.

    Never raises for problems in the set: set-level problems (manifest, files, ids, dialects)
    and per-query problems (parse, statement kind, unknown tables/columns, qualified table
    names, per-engine rendering) are all reported. ``valid`` is true only when there are none.
    """
    report: dict[str, Any] = {"schema": VALIDATION_FORMAT, "valid": False, "problems": [], "queries": []}
    try:
        query_set = load_query_set(source)
    except QuerySetError as error:
        report["problems"] = error.problems
        return report
    report["query_set"] = query_set.identity()
    if benchmark_id is not None and benchmark_id != query_set.benchmark_id:
        report["problems"].append(f"the set is for {query_set.benchmark_id}, not {benchmark_id}")
    engine_ids = list(dict.fromkeys(engines))
    try:
        classes = _engine_classes(engine_ids)
    except ValueError as error:
        report["problems"].append(str(error))
        return report
    pair_problems = {}
    for engine_id, (spec, cls) in classes.items():
        problem = _check_engine_pair(query_set, engine_id, spec, cls, catalog, schema)
        if problem:
            pair_problems[engine_id] = problem
            report["problems"].append(problem)
    unknown_override_engines = sorted({e for q in query_set.queries for e in q.overrides} - set(_all_engine_ids()))
    if unknown_override_engines:
        report["problems"].append(f"overrides name unknown engines: {', '.join(unknown_override_engines)}")
    table_schema = benchmark_schema(query_set.benchmark_id)
    any_query_problem = False
    for query in query_set.queries:
        entry: dict[str, Any] = {
            "id": query.query_id,
            "title": query.title,
            "dialect": query.dialect,
            "source_sha256": query.source_sha256,
            "problems": [],
            "engines": {},
        }
        entry["problems"].extend(query_problems(query, table_schema))
        parsed = not any(problem.startswith("parse:") for problem in entry["problems"])
        for engine_id, (spec, cls) in classes.items():
            if engine_id in pair_problems:
                entry["engines"][engine_id] = {"status": "error", "error": pair_problems[engine_id]}
                continue
            if not parsed and engine_id not in query.overrides:
                entry["engines"][engine_id] = {"status": "error", "error": "the query does not parse"}
                continue
            try:
                rendered, rules, is_override = render_custom_query(
                    query_set, query, engine_id, spec, cls, catalog=catalog, schema=schema
                )
                entry["engines"][engine_id] = {
                    "status": "ok",
                    "dialect": cls.SQLGLOT_DIALECT,
                    "rendered_sql": rendered,
                    "applied_rules": list(rules),
                    "override": is_override,
                }
            except Exception as error:
                message = f"{type(error).__name__}: {_clean(error)}"
                entry["engines"][engine_id] = {"status": "error", "error": message}
                entry["problems"].append(f"{engine_id}: cannot render ({message})")
        any_query_problem = any_query_problem or bool(entry["problems"])
        report["queries"].append(entry)
    report["valid"] = not report["problems"] and not any_query_problem
    return report


def _all_engine_ids() -> list[str]:
    from .registry import engine_specs

    return [spec.engine_id for spec in engine_specs()]


def main(argv=None) -> int:
    """``python -m lakebench_api validate-query-set PATH [--engine E]...``: 0 valid, 1 invalid, 4 bad input."""
    import argparse
    import sys

    parser = argparse.ArgumentParser(prog="python -m lakebench_api validate-query-set")
    parser.add_argument("path", help="Query set folder or zip.")
    parser.add_argument("--benchmark", help="Expected benchmark ID.")
    parser.add_argument("--engine", action="append", default=[], help="Render for this engine (repeatable).")
    parser.add_argument("--catalog")
    parser.add_argument("--schema")
    args = parser.parse_args(argv)
    if not os.path.exists(args.path):
        print(f"Invalid input: {args.path} does not exist", file=sys.stderr)
        return 4
    report = validate_query_set(
        args.path, benchmark_id=args.benchmark, engines=args.engine, catalog=args.catalog, schema=args.schema
    )
    sys.stdout.write(json.dumps(report, sort_keys=True, indent=2) + "\n")
    return 0 if report["valid"] else 1


def tables_read(sql: str, dialect_key: str) -> Optional[set[str]]:
    """Lower-case names of the base tables ``sql`` reads (CTEs resolved per scope); None if unparseable."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.optimizer.scope import traverse_scope

    try:
        tree = sqlglot.parse_one(sql, read=dialect_key)
    except Exception:
        return None
    tables = set()
    for scope in traverse_scope(tree):
        for source in scope.sources.values():
            if isinstance(source, exp.Table) and source.name:
                tables.add(source.name.lower())
    return tables


def tables_to_register(query_set: QuerySet, rendered: Mapping[str, str], engine_dialect: str) -> list[str]:
    """Benchmark tables the SQL that will run reads; every benchmark table if some SQL cannot be parsed."""
    schema = set(benchmark_schema(query_set.benchmark_id))
    needed: set[str] = set()
    for sql in rendered.values():
        read = tables_read(sql, engine_dialect)
        if read is None:  # e.g. an override in syntax SQLGlot does not parse: register everything
            return sorted(schema)
        needed |= read
    return sorted(needed & schema)


def query_problems(query: CustomQuery, schema: Mapping[str, Mapping[str, str]]) -> list[str]:
    """Problems with one query's source SQL (parse, statement kind, tables, columns, qualification)."""
    try:
        tree = _parse(query.sql, _sqlglot_dialect(query.dialect))
    except Exception as error:
        return [f"parse: {_clean(error)}"]
    problems = []
    labels = {
        "unknown_tables": "unknown tables",
        "unknown_columns": "unknown columns",
        "qualified_tables": "table names must be unqualified (LakeBench qualifies them per engine)",
    }
    for key, values in _schema_problems(tree, _sqlglot_dialect(query.dialect), schema).items():
        problems.append(f"{labels[key]}: {', '.join(values)}")
    return problems
